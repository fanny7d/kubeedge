/*
Copyright 2022 The KubeEdge Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package edge

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/klog/v2"

	"github.com/kubeedge/api/apis/common/constants"
	cfgv1alpha2 "github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2"
	"github.com/kubeedge/kubeedge/keadm/cmd/keadm/app/cmd/common"
	"github.com/kubeedge/kubeedge/keadm/cmd/keadm/app/cmd/util"
	"github.com/kubeedge/kubeedge/pkg/containers"
	upgrdeedge "github.com/kubeedge/kubeedge/pkg/upgrade/edge"
	"github.com/kubeedge/kubeedge/pkg/util/execs"
	"github.com/kubeedge/kubeedge/pkg/util/files"
)

const upgradeTips = `WARNING: The upgrade command no longer automatically execute backup. 
If backup is required, please interrupt the current upgrade command and execute the backup command 'keadm backup edge'.`

func NewUpgradeCommand() *cobra.Command {
	var opts UpgradeOptions
	executor := newUpgradeExecutor()
	ctx := context.Background()

	cmd := &cobra.Command{
		Use:   "edge",
		Short: "Upgrade the edge node to the desired version.",
		Long:  "Upgrade the edge node to the desired version.\n" + upgradeTips,
		RunE: func(_cmd *cobra.Command, _args []string) error {
			fmt.Println(upgradeTips)
			// If the opts.UpgradeID is not empty, it means that it‘s the command triggered by the v1alpha1 node upgrade job.
			// At this time, we cannot add input, which will cause the upgrade task to be blocked.
			// The opts.UpgradeID judgment for compatibility with historical versions, It will be removed in v1.23.
			if !opts.Force && opts.UpgradeID == "" {
				fmt.Print("Are you sure you want to proceed? [y/N]: ")
				s := bufio.NewScanner(os.Stdin)
				s.Scan()
				if err := s.Err(); err != nil {
					return err
				}
				if strings.ToLower(s.Text()) != "y" {
					klog.Infof("aborted upgrade operation")
					return nil
				}
			}

			var err error
			defer func() {
				// Report the result of the rollback process.
				reporter := executor.newReporter(opts.UpgradeID, opts.ToVersion)
				if reperr := reporter.Report(err); reperr != nil {
					klog.Errorf("failed to report upgrade result: %v", reperr)
				}
				if err != OccupiedError {
					executor.release()
				}
			}()

			err = executor.prerun(opts)
			if err != nil {
				return err
			}
			err = executor.upgrade(ctx, opts)
			if err != nil {
				return err
			}
			executor.runPostRunHook(opts.PostRun)
			return nil
		},
	}
	AddUpgradeFlags(cmd, &opts)
	return cmd
}

type upgradeExecutor struct {
	baseUpgradeExecutor
}

func newUpgradeExecutor() upgradeExecutor {
	return upgradeExecutor{baseUpgradeExecutor: baseUpgradeExecutor{}}
}

func (executor *upgradeExecutor) prerun(opts UpgradeOptions) error {
	if err := executor.baseUpgradeExecutor.prePreRun(opts.Config); err != nil {
		return err
	}
	if err := executor.baseUpgradeExecutor.postPreRun(opts.PreRun); err != nil {
		return err
	}
	return nil
}

func (executor *upgradeExecutor) upgrade(ctx context.Context, opts UpgradeOptions) (retErr error) {
	// Pull and verify the installation image while the current EdgeCore is still
	// serving workloads. The old Edged cannot protect a directly-created CRI copy
	// sandbox, so the actual binary copy is intentionally done after it stops.
	klog.Infof("Begin to download %s of edgecore", opts.ToVersion)
	image, ctrcli, err := prepareEdgeCoreImage(ctx, opts, executor.cfg)
	if err != nil {
		return fmt.Errorf("failed to prepare edgecore image, err: %v", err)
	}

	stageDirectory := upgradePath(opts.ToVersion)
	if err := os.MkdirAll(stageDirectory, 0755); err != nil {
		return fmt.Errorf("failed to create edgecore upgrade directory %s, err: %v", stageDirectory, err)
	}
	defer func() {
		if err := os.RemoveAll(stageDirectory); err != nil {
			klog.Errorf("failed to remove edgecore binary: %v", err)
		}
	}()

	dest := filepath.Join(constants.KubeEdgeUsrBinPath, constants.KubeEdgeBinaryName)
	previousEdgeCorePath := filepath.Join(stageDirectory, "previous-edgecore")
	if err := files.AtomicFileCopy(dest, previousEdgeCorePath); err != nil {
		return fmt.Errorf("failed to stage current edgecore for automatic recovery, err: %v", err)
	}

	klog.Infof("Upgrade process start ...")
	// From this point onward, any error may leave the service stopped or
	// partially stopped. Always attempt recovery before returning the error.
	recoveryRequired := true
	replacementAttempted := false
	defer func() {
		if retErr == nil || !recoveryRequired {
			return
		}
		if replacementAttempted {
			if restoreErr := files.AtomicFileCopy(previousEdgeCorePath, dest); restoreErr != nil {
				retErr = errors.Join(retErr,
					fmt.Errorf("failed to restore previous edgecore binary: %w", restoreErr))
			}
		}
		if restartErr := runEdgeCore(); restartErr != nil {
			retErr = errors.Join(retErr,
				fmt.Errorf("failed to restart edgecore after upgrade failure: %w", restartErr))
		}
	}()
	// Stop the old Edged before creating the CRI resource-copy sandbox. This is
	// the bootstrap path for versions that do not yet understand the copy guard.
	if err := stopEdgeCoreForUpgrade(); err != nil {
		return fmt.Errorf("failed to stop edgecore, err: %v", err)
	}

	edgecorePath, err := copyEdgeCoreBinary(ctx, opts, image, ctrcli)
	if err != nil {
		return fmt.Errorf("failed to get edgecore binary, err: %v", err)
	}
	// AtomicFileCopy can report a durability error after rename(2) committed the
	// new binary. Mark the replacement attempt first so every error path restores
	// the staged old binary before EdgeCore is restarted.
	replacementAttempted = true
	if err := files.AtomicFileCopy(edgecorePath, dest); err != nil {
		return fmt.Errorf("failed to atomically replace edgecore at %s, err: %v", dest, err)
	}
	// Start new edgecore.
	if err := runEdgeCore(); err != nil {
		return fmt.Errorf("failed to start edgecore, err: %v", err)
	}
	recoveryRequired = false
	klog.Info("Upgrade process successful")
	return nil
}

// stopEdgeCoreForUpgrade stops the systemd unit before creating the temporary
// CRI copy sandbox. Killing only the process is racy with Restart=always and
// can leave a new EdgeCore running while the copy container is being used.
func stopEdgeCoreForUpgrade() error {
	if !util.HasSystemd() {
		return util.KillKubeEdgeBinary(constants.KubeEdgeBinaryName)
	}

	for _, service := range []string{constants.KubeEdgeBinaryName, "edge"} {
		if err := execs.NewCommand(fmt.Sprintf("systemctl cat %s.service >/dev/null 2>&1", service)).Exec(); err != nil {
			continue
		}
		prefix := "sudo "
		if os.Geteuid() == 0 {
			prefix = ""
		}
		cmd := execs.NewCommand(fmt.Sprintf("%ssystemctl stop %s.service", prefix, service))
		if err := cmd.Exec(); err != nil {
			continue
		}
		if err := waitForEdgeCoreExit(); err != nil {
			return err
		}
		return nil
	}
	return util.KillKubeEdgeBinary(constants.KubeEdgeBinaryName)
}

func waitForEdgeCoreExit() error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := execs.NewCommand("pgrep -x edgecore").Exec(); err != nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("edgecore process is still running after systemd stop")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (executor *upgradeExecutor) newReporter(upgradeID, toVersion string) upgrdeedge.Reporter {
	var reporter upgrdeedge.Reporter
	if upgradeID != "" {
		// For compatibility with historical versions, It will be removed in v1.23
		reporter = upgrdeedge.NewTaskEventReporter(upgradeID, upgrdeedge.EventTypeUpgrade, executor.cfg)
	} else {
		reporter = upgrdeedge.NewJSONFileReporter(upgrdeedge.EventTypeUpgrade, executor.currentVersion, toVersion)
	}
	return reporter
}

// prepareEdgeCoreImage pulls the installation-package image and verifies its
// digest before EdgeCore is stopped.
func prepareEdgeCoreImage(
	ctx context.Context,
	opts UpgradeOptions,
	config *cfgv1alpha2.EdgeCoreConfig,
) (string, containers.ContainerRuntime, error) {
	ctrcli, err := containers.NewContainerRuntime(
		config.Modules.Edged.TailoredKubeletConfig.ContainerRuntimeEndpoint,
		config.Modules.Edged.TailoredKubeletConfig.CgroupDriver)
	if err != nil {
		return "", nil, fmt.Errorf("failed to new container runtime, err: %v", err)
	}
	image := opts.Image + ":" + opts.ToVersion
	// Pull installation-package image
	if err := ctrcli.PullImage(ctx, image, nil, nil); err != nil {
		return "", nil, fmt.Errorf("failed to pull image %s, err: %v", image, err)
	}
	// If the ImageDigest is not empty, verify the image.
	if opts.ImageDigest != "" {
		local, err := ctrcli.GetImageDigest(ctx, image)
		if err != nil {
			return "", nil, fmt.Errorf("failed to get image digest of %s, err: %v", image, err)
		}
		if string(local) != opts.ImageDigest {
			return "", nil, fmt.Errorf("image digest of %s is not correct, local: %s, expected: %s",
				image, local, opts.ImageDigest)
		}
	}
	return image, ctrcli, nil
}

// copyEdgeCoreBinary obtains the edgecore binary from a prepared image. The
// caller is responsible for stopping an old EdgeCore that does not understand
// the resource-copy guard before invoking this function.
func copyEdgeCoreBinary(
	ctx context.Context,
	opts UpgradeOptions,
	image string,
	ctrcli containers.ContainerRuntime,
) (string, error) {
	// Copy edgecore binary from the image to the upgrade path.
	containerFilePath := filepath.Join(constants.KubeEdgeUsrBinPath, constants.KubeEdgeBinaryName)
	hostPath := filepath.Join(upgradePath(opts.ToVersion), constants.KubeEdgeBinaryName)
	files := map[string]string{containerFilePath: hostPath}
	if err := ctrcli.CopyResources(ctx, image, files); err != nil {
		// Some containerd installations cannot create a temporary CRI sandbox
		// while EdgeCore is stopped. The image is already present and can be
		// copied directly from a read-only containerd snapshot in that case.
		klog.Warningf("CRI resource copy failed, trying direct containerd snapshot copy: %v", err)
		if fallbackErr := copyEdgeCoreFromContainerdSnapshot(ctx, image, hostPath); fallbackErr != nil {
			return "", fmt.Errorf("failed to copy edgecore from %s in the image %s to host %s, CRI err: %v, containerd fallback err: %v",
				containerFilePath, image, hostPath, err, fallbackErr)
		}
	}
	return hostPath, nil
}

// copyEdgeCoreFromContainerdSnapshot copies EdgeCore without creating a CRI
// sandbox. It is a fallback for containerd nodes where RunPodSandbox is
// unavailable during an EdgeCore stop, while ctr can still mount the pulled
// installation image.
func copyEdgeCoreFromContainerdSnapshot(ctx context.Context, image, hostPath string) (retErr error) {
	if _, err := exec.LookPath("ctr"); err != nil {
		return fmt.Errorf("ctr is not available: %w", err)
	}
	mountDirectory, err := os.MkdirTemp("", "kubeedge-image-mount-")
	if err != nil {
		return fmt.Errorf("create image mount directory: %w", err)
	}
	defer os.RemoveAll(mountDirectory)

	mounted := false
	defer func() {
		if !mounted {
			return
		}
		unmountCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := runCtrCommand(unmountCtx, "-n", "k8s.io", "images", "unmount", mountDirectory); err != nil && retErr == nil {
			retErr = fmt.Errorf("unmount image snapshot: %w", err)
		}
	}()

	mountCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err := runCtrCommand(mountCtx, "-n", "k8s.io", "images", "mount", image, mountDirectory); err != nil {
		return fmt.Errorf("mount image with ctr: %w", err)
	}
	mounted = true

	sourcePath := filepath.Join(mountDirectory, constants.KubeEdgeUsrBinPath, constants.KubeEdgeBinaryName)
	info, err := os.Stat(sourcePath)
	if err != nil {
		return fmt.Errorf("stat mounted edgecore %s: %w", sourcePath, err)
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return fmt.Errorf("mounted edgecore %s is not a non-empty regular file", sourcePath)
	}
	if err := files.AtomicFileCopy(sourcePath, hostPath); err != nil {
		return fmt.Errorf("copy mounted edgecore to %s: %w", hostPath, err)
	}
	return nil
}

func runCtrCommand(ctx context.Context, args ...string) error {
	command := exec.CommandContext(ctx, "ctr", args...)
	output, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("ctr %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
	return nil
}

// upgradePath returns the path of the upgrade directory.
func upgradePath(ver string) string {
	return filepath.Join(common.KubeEdgeUpgradePath, ver)
}
