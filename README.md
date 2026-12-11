# CIDN - Content Intelligent Distribution Network

CIDN is a Kubernetes-based distributed content delivery and caching system designed for high-performance, parallel downloads and uploads across multiple storage backends. It provides intelligent chunking, multipart upload management, and distributed task execution.

## Overview

CIDN orchestrates large file transfers by breaking them into chunks and distributing work across multiple runners. It supports multiple storage backends (S3, MinIO, etc.) and provides a web UI for monitoring transfer progress in real-time.

### Key Features

- **Distributed Downloads/Uploads**: Parallel chunk-based transfers across multiple runners
- **Multi-Backend Support**: Works with S3-compatible storage backends (MinIO, AWS S3, etc.)
- **Intelligent Chunking**: Automatic file splitting with configurable chunk sizes
- **Multipart Upload Management**: Handles large file uploads efficiently
- **Authentication Management**: Bearer token handling for authenticated sources
- **Real-time Monitoring**: Web UI showing transfer progress, speeds, and status
- **Kubernetes Native**: Built on Kubernetes API patterns with Custom Resource Definitions (CRDs)
- **High Availability**: Supports multiple replicas of all components

## Architecture

CIDN consists of four main components:

### 1. API Server
The central control plane that exposes a Kubernetes-compatible API for managing CIDN resources:
- **Blob**: Represents a complete file to be transferred
- **Chunk**: Represents a piece of a Blob (for parallel transfers)
- **Bearer**: Manages authentication tokens for protected resources
- **Multipart**: Coordinates multipart upload operations

### 2. Controller Manager
Orchestrates the lifecycle of CIDN resources:
- **Blob Controller**: Manages blob lifecycle and chunk creation
- **Chunk Controller**: Handles chunk state transitions
- **Bearer Controller**: Manages authentication tokens
- **Release Controllers**: Cleanup and resource management
- **Chunk Scheduler**: Assigns pending chunks to `Ready` runners within their capacity, in priority order: a transfer goes to the runner with the least share of its capacity taken, so that transfers spread over the runners in proportion to their capacity, and among runners as loaded as each other to the one that downloads fastest from the chunk's source host. One in four assignments goes to the chunk waiting longest past 10 minutes, so lower priorities do not starve; a chunk assigned and not started within a minute is taken back, also when its runner is gone. Releases the chunks of a runner silent for 40s and marks it `Unknown` (time the scheduler itself was cut off from the apiserver does not count), and keeps a runner off a host that answered `429`. It passes as soon as a chunk can be assigned, and says in its log what keeps chunks pending while slots are free: a bearer without a token, a predecessor not assigned yet, hosts throttling the free runners, or runners at their bandwidth

### 3. Runner
Executes actual download/upload tasks:
- Reports itself as a `Runner` resource with its capacity and a heartbeat, as a kubelet reports its Node
- Watches and runs only the chunks the controller manager assigns to it
- Handles HTTP requests with resume capability
- Verifies checksums (SHA256)
- Reports progress back to API server

### 4. Web UI
Provides real-time monitoring:
- View all active transfers
- Monitor download/upload speeds
- Track progress with visual indicators
- View errors and retry status

## Installation

### Prerequisites

- Docker and Docker Compose
- Go 1.24.3 or later (for building from source)
- Kubernetes cluster (optional, for production deployment)

### Quick Start with Docker Compose

1. Clone the repository:
```bash
git clone https://github.com/OpenCIDN/cidn.git
cd cidn
```

2. Start all services:
```bash
docker compose up -d
```

This will start:
- etcd (for API server storage)
- MinIO (example storage backend, 2 replicas)
- API Server (port 6443)
- Controller Manager (2 replicas)
- Runners (8 replicas)
- Web UI (port 8080)

3. Access the Web UI:
```
http://localhost:8080
```

### Building from Source

```bash
# Build all components
make build

# Or build individual components
go build -o bin/apiserver ./cmd/apiserver
go build -o bin/controller-manager ./cmd/controller-manager
go build -o bin/runner ./cmd/runner
go build -o bin/webui ./cmd/webui
```

## Configuration

### API Server

The API server requires:
- `--etcd-servers`: etcd endpoints for storage
- `--user`: A user of the API, as `name:password,group`; give it once for each user, at least once. Clients authenticate with HTTP Basic, as in `--master=https://name:password@apiserver:6443`

The group of a user decides what it may do:

| Group | For | May |
| --- | --- | --- |
| `cidn:controller-manager` | Controller managers and administrators | Everything |
| `cidn:runner` | Runners | Read chunks and bearers and write their status; register, report and delete `Runner` objects |
| `cidn:viewer` | The Web UI | Read blobs, chunks and runners |

Other options:
- `--secure-port`: HTTPS port to listen on (default 6443)

Example:
```bash
./apiserver \
  --etcd-servers=http://etcd:2379 \
  --secure-port=6443 \
  --user=admin:admin-pwd,cidn:controller-manager \
  --user=runner:runner-pwd,cidn:runner \
  --user=viewer:viewer-pwd,cidn:viewer
```

### Controller Manager

Key configuration options:
- `--master`: API server endpoint
- `--storage-url`: Storage backend URLs (can specify multiple)
- `--user`: Credentials for the token endpoints of sources, as `name:password,host[,host...]`; a `Bearer` whose URL is on one of the hosts is fetched with them

Example:
```bash
./controller-manager \
  --master=https://admin:admin-pwd@apiserver:6443 \
  --insecure-skip-tls-verify \
  --storage-url=minio-1://minioadmin:minioadmin@myminio.us-east-1?forcepathstyle=true&secure=false&chunksize=104857600&regionendpoint=http://minio-1:9000 \
  --storage-url=minio-2://minioadmin:minioadmin@myminio.us-east-1?forcepathstyle=true&secure=false&chunksize=104857600&regionendpoint=http://minio-2:9000
```

Storage URL format:
```
<backend>://<access-key>:<secret-key>@<bucket>.<region>?<parameters>
```

Parameters:
- `forcepathstyle=true`: Use path-style URLs (required for MinIO)
- `secure=false`: Disable TLS
- `chunksize=<bytes>`: Chunk size for uploads
- `regionendpoint=<url>`: S3 endpoint URL

### Runner

Key configuration options:
- `--master`: API server endpoint
- `--handler-name`: Unique name for this runner instance
- `--concurrency` / `--light-concurrency`: Chunks run at once, with and without a destination
- `--heartbeat-duration`: Interval between heartbeats (default 10s, at most 13s: a runner silent for 40s counts as gone)
- `--update-duration`: Interval between progress updates of running chunks (default 5s)
- `--bandwidth`: Bytes per second the runner can download, like `100Mi`; the scheduler stops assigning transfers to a runner using 90% of it

Each runner reports a `Runner` resource: capacity, heartbeat, throughput and the hosts it talks to. Set `spec.unschedulable: true` on it to stop new assignments, like cordoning a node. Unlike a node, the cordon lasts only as long as that runner process: a runner deletes its `Runner` when it exits, and its default name includes its start time, so a restarted runner registers a new, schedulable one.

Example:
```bash
./runner \
  --master=https://runner:runner-pwd@apiserver:6443 \
  --insecure-skip-tls-verify
```

### Web UI

Key configuration options:
- `--master`: API server endpoint
- `--port`: HTTP port to listen on

Example:
```bash
./webui \
  --master=https://viewer:viewer-pwd@apiserver:6443 \
  --insecure-skip-tls-verify \
  --port=8080
```

## Usage

### Creating a Download Task

Create a Blob resource to download a file:

```yaml
apiVersion: task.cidn.io/v1alpha1
kind: Blob
metadata:
  name: example-download
spec:
  source:
    - url: "https://example.com/large-file.bin"
  destination:
    - name: "minio-1"
      path: "/downloads/large-file.bin"
    - name: "minio-2"
      path: "/downloads/large-file.bin"
  priority: 100
  chunkSize: 104857600  # 100MB chunks
  chunksNumber: 10
  maximumRunning: 3
  maximumPending: 1
  contentSha256: "sha256-hash-here"  # optional verification
```
