# Compile the static executable for the target architecture before building.
FROM scratch
COPY --chmod=0755 binary /app
USER 65532:65532
ENTRYPOINT ["/app"]
