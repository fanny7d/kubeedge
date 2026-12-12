package helm

import (
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart"

	"github.com/kubeedge/kubeedge/manifests"
)

// TestNewGenericRenderer tests the creation of a new Renderer instance
func TestNewGenericRenderer(t *testing.T) {
	mockFS := fstest.MapFS{}
	testDir := "testdir"
	componentName := "testcomponent"
	namespace := "testnamespace"
	profileValsMap := map[string]interface{}{
		"key": "value",
	}
	skipCRDs := true

	renderer := NewGenericRenderer(
		mockFS,
		testDir,
		componentName,
		namespace,
		profileValsMap,
		skipCRDs,
	)

	assert.NotNil(t, renderer)
	assert.Equal(t, namespace, renderer.namespace)
	assert.Equal(t, componentName, renderer.componentName)
	assert.Equal(t, testDir, renderer.dir)
	assert.Equal(t, mockFS, renderer.files)
	assert.Equal(t, profileValsMap, renderer.profileValsMap)
	assert.Equal(t, skipCRDs, renderer.skipCRDs)
}

// TestLoadChart tests the chart loading functionality
func TestLoadChart(t *testing.T) {
	mockFS := fstest.MapFS{
		"testdir/Chart.yaml": &fstest.MapFile{
			Data: []byte(`apiVersion: v2
name: testchart
version: 1.0.0`),
		},
		"testdir/values.yaml": &fstest.MapFile{
			Data: []byte(`key: value`),
		},
		"testdir/templates/deployment.yaml": &fstest.MapFile{
			Data: []byte(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Release.Name }}`),
		},
	}

	renderer := NewGenericRenderer(
		mockFS,
		"testdir",
		"testcomponent",
		"default",
		map[string]interface{}{},
		false,
	)

	err := renderer.LoadChart()

	assert.NoError(t, err)
	assert.NotNil(t, renderer.chart)
	assert.Equal(t, "testchart", renderer.chart.Metadata.Name)
}

// TestLoadChartError tests error handling in chart loading
func TestLoadChartError(t *testing.T) {
	mockFS := fstest.MapFS{}

	renderer := NewGenericRenderer(
		mockFS,
		"nonexistent",
		"testcomponent",
		"default",
		map[string]interface{}{},
		false,
	)

	err := renderer.LoadChart()

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "component \"testcomponent\" does not exist")
}

// TestRenderManifest tests the manifest rendering functionality
func TestRenderManifest(t *testing.T) {
	renderer := &Renderer{
		namespace:     "default",
		componentName: "testcomponent",
		chart: &chart.Chart{
			Metadata: &chart.Metadata{
				Name:    "testchart",
				Version: "1.0.0",
			},
			Templates: []*chart.File{
				{
					Name: "templates/deployment.yaml",
					Data: []byte(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Release.Name }}
  namespace: {{ .Release.Namespace }}`),
				},
			},
		},
		profileValsMap: map[string]interface{}{},
		skipCRDs:       false,
	}

	manifest, err := renderer.RenderManifest()

	assert.NoError(t, err)
	assert.Contains(t, manifest, "apiVersion: apps/v1")
	assert.Contains(t, manifest, "kind: Deployment")
	assert.Contains(t, manifest, "name: kubeedge")
	assert.Contains(t, manifest, "namespace: default")
}

// TestRenderManifestFiltered tests the filtered manifest rendering
func TestRenderManifestFiltered(t *testing.T) {
	renderer := &Renderer{
		namespace:     "default",
		componentName: "testcomponent",
		chart: &chart.Chart{
			Metadata: &chart.Metadata{
				Name:    "testchart",
				Version: "1.0.0",
			},
			Templates: []*chart.File{
				{
					Name: "templates/deployment.yaml",
					Data: []byte(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Release.Name }}`),
				},
				{
					Name: "templates/service.yaml",
					Data: []byte(`apiVersion: v1
kind: Service
metadata:
  name: {{ .Release.Name }}`),
				},
			},
		},
		profileValsMap: map[string]interface{}{},
		skipCRDs:       false,
	}

	filter := func(name string) bool {
		return name == "templates/deployment.yaml"
	}

	manifest, err := renderer.RenderManifestFiltered(filter)

	assert.NoError(t, err)
	assert.Contains(t, manifest, "kind: Deployment")
	assert.NotContains(t, manifest, "kind: Service")
}

// TestGetFilesRecursive tests the recursive file listing functionality
func TestGetFilesRecursive(t *testing.T) {
	mockFS := fstest.MapFS{
		"root/file1.txt":            &fstest.MapFile{Data: []byte("content1")},
		"root/dir/file2.txt":        &fstest.MapFile{Data: []byte("content2")},
		"root/dir/subdir/file3.txt": &fstest.MapFile{Data: []byte("content3")},
	}

	files, err := GetFilesRecursive(mockFS, "root")

	assert.NoError(t, err)
	assert.Len(t, files, 3)
	assert.Contains(t, files, "root/file1.txt")
	assert.Contains(t, files, "root/dir/file2.txt")
	assert.Contains(t, files, "root/dir/subdir/file3.txt")
}

func TestControllerProfileAndReusedValues(t *testing.T) {
	profile, err := MergeProfileValues("profiles/version.yaml", []string{
		"controllerManager.enable=true", "controllerManager.healthProbes.port=9123",
	})
	require.NoError(t, err)
	renderer := NewGenericRenderer(manifests.BuiltinOrDir(""), "charts/cloudcore", "cloudcore", "kubeedge", profile, true)
	require.NoError(t, renderer.LoadChart())
	render := func() string {
		output, err := renderer.RenderManifestFiltered(func(name string) bool {
			return name == "templates/deployment_controllermanager.yaml" ||
				name == "templates/pdb_controllermanager.yaml" || name == "templates/pdb_cloudcore.yaml"
		})
		require.NoError(t, err)
		require.Contains(t, output, "replicas: 1")
		require.Contains(t, output, "type: Recreate")
		require.NotContains(t, output, "rollingUpdate:")
		return output
	}
	output := render()
	require.Contains(t, output, "kubeedge/controller-manager:v1.23.1")
	require.Contains(t, output, "--health-probe-bind-address=:9123")
	require.Contains(t, output, "containerPort: 9123")
	require.Contains(t, output, "kind: PodDisruptionBudget")

	// Helm --reuse-values replaces chart defaults with the previous chart's values.
	renderer.profileValsMap = nil
	controller := renderer.chart.Values["controllerManager"].(map[string]interface{})
	controller["enable"] = true
	for _, name := range []string{"replicaCount", "strategy", "podDisruptionBudget", "healthProbes"} {
		delete(controller, name)
	}
	delete(renderer.chart.Values["cloudCore"].(map[string]interface{}), "podDisruptionBudget")
	output = render()
	require.NotContains(t, output, "kind: PodDisruptionBudget")
	require.NotContains(t, output, "livenessProbe:")
	require.NotContains(t, output, "health-probe-bind-address")
}
