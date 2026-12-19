# Docker layer

One image, used by every service; the role is chosen by the container command.

| Service | Runs |
|---|---|
| `namenode` | HDFS metadata |
| `resourcemanager` | YARN scheduler |
| `worker` | DataNode and NodeManager |
| `history` | MapReduce and Spark history servers |
| `client` | submits jobs; the project folders are mounted here |

The `Dockerfile` builds and tests the Java jar with Maven, then installs Hadoop and Spark with checksum verification, choosing the native build for the machine.

| Setting | Value | Why |
|---|---|---|
| `dfs.blocksize` | 128 MB | the Hadoop default |
| `dfs.replication` | 3 | safe scale-down |
| NodeManager | 3 vcores, 2.5 GB | one ApplicationMaster plus one 2-core executor |
| Resource calculator | Dominant Resource | counts CPU as well as memory |
| Spark executors | 3 × 2 cores × 1 GB | one per worker |

HDFS data lives inside the containers, so `make down` empties it.
