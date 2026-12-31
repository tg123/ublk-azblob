# Share one BitLocker NTFS snapshot across two workers

`worker-01` and `worker-02` mount the same `ReadOnlyMany` PVC at `/data`.
Only the gateway unlocks BitLocker. Each worker proves its own TPM identity
for a fresh TLS stream; neither receives the unlock credential.

## Prepare the gateway

Use a cleanly unmounted BitLocker **partition** in an Azure page blob snapshot,
not a whole partitioned disk or VHDX. The gateway needs ublk, cryptsetup with
BITLK support, Azure read access (managed identity below), and a TLS certificate
for the hostname in [values.yaml](values.yaml).

1. [Enroll both workers](../../deploy/chart/README.md#1-enroll-the-node).
   Replace the placeholders in [approvals.json](approvals.json) with each
   worker's public AK and approved PCR digest. Use the Kubernetes node names
   in both that file and the [reader manifest](../../deploy/example/bitlocker.yaml).
2. Set the **same exact HTTPS snapshot URL** in both approval entries and
   `values.yaml`, without a SAS. Copy `approvals.json` to `/etc/ublk/` on
   the gateway. Do not put any private keys or passwords in these files.

On the gateway, run the following as root. Leave the first command running:

```sh
export UBLK_BLOB_URL="$(jq -er '.[0].volumes[0]' /etc/ublk/approvals.json)"
ublk-azblob --msi run --size 0
```

In a second terminal, verify which device the first command created and
substitute it for `/dev/ublkb0`. Enter the volume password at the prompt.
The gateway trusts the operator to pair the right device with the URL.

```sh
export UBLK_BLOB_URL="$(jq -er '.[0].volumes[0]' /etc/ublk/approvals.json)"
cryptsetup open --type bitlk --readonly /dev/ublkb0 shared-ntfs
ublk-azblob bitlocker-gateway --device /dev/mapper/shared-ntfs \
  --tls-cert /run/tls/fullchain.pem --tls-key /run/tls/key.pem \
  --approval-file /etc/ublk/approvals.json
```

## Mount and verify

Use a driver image built with BitLocker support. Both workers need ublk and
the [node memory-encryption prerequisites](../../deploy/chart/README.md#3-enable-a-storageclass).
Configure the [controller's Azure credentials](../../deploy/chart/README.md#quick-start-per-namespace-mode)
in the workload namespace so it can stat the snapshot. For a fresh install,
run from the repository root with `IMAGE_REPOSITORY` and `IMAGE_TAG` set:

```sh
helm install csi-ublk-azblob deploy/chart --namespace kube-system \
  -f examples/bitlocker/values.yaml \
  --set-string image.repository="$IMAGE_REPOSITORY" --set-string image.tag="$IMAGE_TAG"
kubectl apply -f deploy/example/bitlocker.yaml
kubectl rollout status deployment/windows-readers
kubectl get pods -l app=windows-reader -o wide
kubectl logs -l app=windows-reader --prefix
```

Expect one pod per worker. Each checks the read-only mount and lists `/data`
without logging filenames.
An approved node can copy plaintext. Removing its approval blocks new streams,
not an existing one. See [gateway trust and availability](../../deploy/chart/README.md#read-only-bitlocker-ntfs).

To clean up, run `kubectl delete -f deploy/example/bitlocker.yaml`. After
the pods unmount, stop the gateway, run `cryptsetup close shared-ntfs`, then
stop `ublk-azblob run`. The Azure snapshot is not deleted.
