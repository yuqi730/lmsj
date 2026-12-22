# LMSJ

LMSJ (**Limited-Memory Spatial Join**) is a Spark-based spatial join engine for
workloads whose complete intermediate state cannot safely remain in executor
memory. It builds memory-aware spatial partitions, groups them into bounded jobs,
and executes partition-local joins with configurable concurrency.

Use the [engineering overlay guide](#engineering-overlays) for geometry
results, workload-based refinement and repeatable Parquet or PostGIS writes.

## Default count pipeline

The full execution path is:

1. Read the two spatial datasets and normalize their geometries.
2. Build summaries and compact binary-backed feature descriptors.
3. Construct and refine spatial partitions according to the configured memory
   threshold.
4. Assign features to effective partitions and build per-partition load profiles.
5. Group effective partitions into jobs that fit the execution budget.
6. Dispatch jobs sequentially or concurrently.
7. Run partition-local filter/refine joins and aggregate the final match count.

The `memory` working-set mode reuses serialized partition data in Spark storage.
The `disk-hybrid` mode materializes partition data outside executor memory and
reloads only the partitions required by each job.

## Package guide

| Package | Responsibility |
| --- | --- |
| `common` | Configuration keys, option parsing, dataset summaries, and accumulators. |
| `core.algorithms` | Plane-sweep filtering, exact geometry refinement, duplicate avoidance, and geometry splitting. |
| `core.partitioning` | Grid, STR, KD-tree, Hilbert, and memory-aware LAHilbert partition construction and refinement. |
| `core.partitioning.helper` | Compact feature descriptors, hierarchy construction, and partition-assignment strategies. |
| `cost` | Partition load, cost, and complexity profiles used during job planning. |
| `execution` | Capacity-first dynamic-programming job grouping, queue planning, bounded dispatch, and per-job execution results. |
| `operator` | Public read, partition, and full spatial-join pipeline APIs. |
| `io` | Distributed Parquet and PostGIS writers and the `OverlaySink` extension point. |
| `geom` / `geom.util` | Geometry-backed feature types, envelopes, binary geometry metadata, readers, and writers. |
| `io.reader` | CSV/WKT, GeoJSON, and Shapefile input support. |
| `index` | Global-index construction and partition-criterion handling. |
| `synopses` | Histograms and feature-size/complexity estimators. |
| `sql` | Spark SQL geometry data type and binary geometry conversion. |
| `utils` | Primitive collections, serialization adapters, file helpers, and CRS support. |
| `examples` | Runnable local and Spark standalone full-pipeline examples. |

## Requirements

- JDK 8
- Maven 3.8 or later
- Apache Spark 3.2.x with Scala 2.12
- PowerShell 5.1 or later when using the supplied script

Set `SPARK_HOME` or ensure `spark-submit` is available on `PATH`.

## Build

```powershell
cd LMSJ
mvn clean package
```

The runnable JAR is generated at `target/LMSJ-1.0-SNAPSHOT.jar`.

## Input formats

The reader can auto-detect `.csv`, `.geojson`, and `.shp` inputs. Explicit format
examples include:

| Value | Meaning |
| --- | --- |
| `auto` | Detect the format from the path and file content. |
| `wkt(0)` | Read WKT geometry from CSV column 0. |
| `wkt(geometry)` | Read WKT from a header column named `geometry`; use `-SkipHeader`. |
| `point(0,1)` | Read point X/Y coordinates from CSV columns 0 and 1. |
| `envelope(0,1,2,3)` | Read minimum/maximum X/Y values from four columns. |
| `geojson` | Read GeoJSON features. |
| `shapefile` | Read a `.shp`, a compatible `.zip`, or a directory of shapefiles. |

For CSV input, the default separator is a tab. Pass `-Separator ','` for comma
separation and `-SkipHeader` when the first row contains column names.

## Full-pipeline example

[`FullPipelineExample`](src/main/java/cn/edu/whu/spatialJoin/examples/FullPipelineExample.java)
contains two public static entry points:

```java
SpatialJoinResult localResult = FullPipelineExample.runLocal(args);
SpatialJoinResult clusterResult = FullPipelineExample.runStandalone(args);
```

Its `main` method selects one of them through `--mode=local` or
`--mode=standalone`. Both methods execute the complete partition-aware pipeline;
only the Spark master and resource placement differ.

## Run with PowerShell

The recommended entry point is
[`scripts/run_full_pipeline.ps1`](scripts/run_full_pipeline.ps1). The script builds
the JAR when it is missing, locates `spark-submit`, supplies Spark resource
arguments, and forwards LMSJ options to the example class.

### Local mode

```powershell
.\scripts\run_full_pipeline.ps1 `
  -Mode Local `
  -LeftPath 'D:\data\left.csv' `
  -RightPath 'D:\data\right.csv' `
  -Format 'wkt(0)' `
  -Separator ',' `
  -LocalThreads 8 `
  -DriverMemory 2g `
  -PartitionThreshold 128m
```

Local mode uses `local[N]`, where `N` is controlled by `-LocalThreads`. Use
`-LocalThreads '*'` to use all logical processors.

### Spark standalone mode

Start the Spark master and workers first, then run:

```powershell
.\scripts\run_full_pipeline.ps1 `
  -Mode Standalone `
  -Master 'spark://spark-master-host:7077' `
  -LeftPath 'hdfs:///data/left.geojson' `
  -RightPath 'hdfs:///data/right.geojson' `
  -Format geojson `
  -DriverMemory 2g `
  -ExecutorMemory 2g `
  -ExecutorCores 6 `
  -ExecutorInstances 2 `
  -DefaultParallelism 30 `
  -ShufflePartitions 50 `
  -PartitionThreshold 128m `
  -ThreadPoolSize 6 `
  -MaxConcurrentJobs 6 `
  -MaxPartitionsPerJob 12
```

Every worker must be able to access the input paths. Use HDFS or another shared
filesystem for cluster runs; a driver-local path is generally not visible to
remote workers.

### Script parameters for the stable count profile

| Parameter | Default | Purpose |
| --- | --- | --- |
| `-Mode` | `Local` | Select `Local` or `Standalone`. |
| `-LeftPath`, `-RightPath` | required | Input dataset paths. |
| `-Format` | `auto` | Common format for both inputs. |
| `-LeftFormat`, `-RightFormat` | empty | Override the format for one side. |
| `-Master` | `spark://localhost:7077` | Standalone master URL. |
| `-LocalThreads` | `*` | Local Spark worker-thread count. |
| `-DriverMemory` | `2g` | Driver heap passed to `spark-submit`. |
| `-ExecutorMemory` | `2g` | Heap per standalone executor. |
| `-ExecutorCores` | `6` | Cores per standalone executor. |
| `-ExecutorInstances` | `2` | Used with executor cores to derive Spark standalone total executor cores. |
| `-DefaultParallelism` | `30` | Default Spark task parallelism. |
| `-ShufflePartitions` | `50` | Spark SQL shuffle partition count. |
| `-SchedulerMode` | `FAIR` | Spark scheduler mode used by concurrent jobs. |
| `-LocalityWait` | `0s` | Avoid locality-delay bias between concurrent task units. |
| `-PartitionThreshold` | `128m` (stable), automatic (engineering) | Upper load threshold per partition. `-PartitionSize` is an alias. |
| `-PartitionSafetyFraction` | `0.8` | Safety factor for the engineering per-core budget and the LAHilbert resource estimate. |
| `-ComplexityMode` | `exact-binary` | Binary metadata detail retained in partition profiles. |
| `-PartitionIntensityMode` | `ci-hybrid` | Task-unit intensity metric. |
| `-PartitionIntensityCiAlpha` | `0.6` | Feature-count weight in the CI hybrid metric. |
| `-SplitThreshold` | `256` | Vertex threshold that triggers pre-partition geometry splitting. |
| `-PrePartitionSplitEnabled` | `true` | Enable the stable pre-partition split path. |
| `-PrePartitionSplitMaxFragments` | `512` | Maximum fragments generated for one source geometry. |
| `-PrePartitionSplitMaxDepth` | `8` | Maximum recursive pre-split depth. |
| `-RefinementStrategy` | `object-center-offset-axis-load` | LAHilbert recursive refinement strategy. |
| `-RecursiveAggregateMbrPruningEnabled` | `true` | Prune recursively when aggregate left/right MBRs are disjoint. |
| `-RefinementEffectivePruningEnabled` | `true` | Remove ineffective leaves before constructing the final plan. |
| `-PartitionRoutingMode` | `grid-directory` | Route objects through the LAHilbert grid directory. |
| `-SharedMaxRefinementDepth` | `-1` | Unlimited shared LAHilbert/KD/STR refinement depth. |
| `-WorkingSetMode` | `auto` | Select `memory` or `disk-hybrid` with the stable file-size/budget rule. |
| `-ExecutionMode` | `concurrent` | Execute planned jobs concurrently or sequentially. |
| `-ThreadPoolSize` | `6` | Driver-side job-dispatch thread count. |
| `-MaxConcurrentJobs` | `6` | Safety ceiling for simultaneously active jobs. |
| `-MaxPartitionsPerJob` | `12` | Upper bound on effective partitions packed into one task unit. |
| `-JobMemoryBudgetRatio` | `0.8` | Fraction of the global execution budget available when packing one task unit. |
| `-InputSampleFraction` | `1.0` | Read the complete input by default. |
| `-InputSampleSeed` | `2026052501` | Deterministic sampling seed. |
| `-DiskMaterializationBasePath` | `D:/sj_temp` | Base directory for disk-hybrid materialization. |
| `-Separator` | empty | CSV separator; the reader default is a tab. |
| `-SkipHeader` | off | Skip and interpret the first CSV row as a header. |
| `-LogLevel` | `WARN` | Spark log level used by the example. |
| `-Build` | off | Force a Maven rebuild even if the JAR exists. |
| `-SparkHome` | `$env:SPARK_HOME` | Explicit Spark installation directory. |

### Pass advanced options

Use `-ExtraOption` to forward configuration keys that are not exposed as named
script parameters. The following example supplies an explicit per-task-unit
memory budget while keeping the rest of the stable execution profile unchanged:

```powershell
.\scripts\run_full_pipeline.ps1 `
  -Mode Local `
  -LeftPath 'D:\data\left.csv' `
  -RightPath 'D:\data\right.csv' `
  -Format 'wkt(0)' `
  -ExtraOption @(
    '--sj.execution.job.memoryBudget=2g'
  )
```

Supported advanced namespaces include `sj.*`, `lahilbert.*`, `pcriterion`, and
`spark.*`. Named parameters take care of the most common settings; advanced
options are intended for algorithm and resource tuning.

## Engineering overlays

Supply `-Operation` or `-PartitionStrategy` to select the engineering pipeline.
The PowerShell script also selects it when you pass a new grid, split-mode,
ID or output option. With none of these options, the [stable count
profile](#stable-execution-profile) keeps its original defaults.

### Write distributed WKB and Parquet

After building the JAR, run this example from the project root. Both CSV files
use tab-separated columns named `id` and `geometry` with WKT in the latter.
Choose an unused output directory and give each input snapshot a namespace.

```powershell
$overlay = @{
    LeftPath = 'D:\data\parcels.csv'
    RightPath = 'D:\data\zones.csv'
    Format = 'wkt(geometry)'
    SkipHeader = $true
    LeftId = 'id'
    RightId = 'id'
    ResultNamespace = 'parcels-zones-v1'
    Operation = 'Intersection'
    PartitionStrategy = 'Quadtree'
    PartitionSafetyFraction = 0.8
    InitialOrderBase = 2
    SplitMode = 'both'
    SplitThreshold = 2048
    ComputeSplitThreshold = 1024
}
.\scripts\run_full_pipeline.ps1 @overlay -OutputPath 'D:\results\batch01'
```

For standalone execution, add `-Mode Standalone -Master spark://master:7077`
and use paths accessible to all workers for both inputs and outputs.

| Operation | Result |
| --- | --- |
| `Intersects` | Count distinct matching source pairs. Omit the output path. |
| `Intersection` | One intersection per matching fragment pair. An unsplit feature is a single input geometry. |
| `Difference` | Left fragment minus right fragment for each intersecting pair. |
| `Symmetric-Difference` | Symmetric difference of each intersecting fragment pair. |

Each scheduled job runs the plane sweep and applies the selected JTS
operation to the two pieces. Each output row carries the original feature
IDs and attributes from both layers. Use `-SplitMode off`
to compute on intact geometry pairs. Clipping can introduce small coordinate
changes and alter the dimension of a contact.

To run pairwise difference with the same inputs as above, set the operation
and choose a fresh output directory.

```powershell
$difference = $overlay.Clone()
$difference.Operation = 'Difference'
.\scripts\run_full_pipeline.ps1 @difference -OutputPath 'D:\results\difference01'
```

If A intersects B1 and B2, the job computes A minus B1 and A minus B2
independently. The two results can overlap, including when B1 and B2
are fragments of the same feature. Preserve both rows. Unmatched pieces
produce no rows. A boundary-only contact can leave the left geometry intact.
Both difference operations check exact intersection first, so disjoint
geometries with overlapping bounding boxes never produce a difference row.

By default empty results are dropped. `-KeepEmptyGeometry` retains empty
differences such as a fully covered left piece, and empty intersections
from bounding-box candidates. The default `-OutputDimension -1` keeps all dimensions. Values
`0`, `1` and `2` select points, lines and polygons respectively.
Use a common CRS for both inputs. Mixed SRIDs are rejected. `-Srid` sets the
output label only and leaves coordinates unchanged.

`Union` and `Dissolve-Union` are reserved for future work. New pairwise
operations can be registered in `OverlayConfig.pairOperations`.

### Partitioning and geometry splitting

| Option | Engineering behavior |
| --- | --- |
| `-PartitionThreshold` | Defaults to 70% of the per-core budget. Explicit sizes must be positive and strictly below that budget. |
| `-PartitionSafetyFraction` | Defaults to `0.8`. Accepts values greater than zero and at most `1`, e.g. `0.7`. |
| `-InitialOrderBase` | Defaults to `2` for a finer grid. Select `4` to start with fewer cells. |
| `-InitialOrder` | `auto` uses the ceiling of the base-2 or base-4 logarithm of the estimated number of partitions. Order n requests a 2ⁿ by 2ⁿ grid. If floating-point rounding makes adjacent boundaries coincide, LMSJ halves the cell count on that axis until the boundaries are distinct or only one cell remains. Set `0` to start with one cell. |
| `-MaxInitialOrder`, `-MaxInitialCells` | Default initial caps of `8` and `65536`. Refinement continues for overloaded cells. |
| `-PartitionStrategy` | `Quadtree` divides cells equally. `KDTree` estimates a load median on the longer axis. `RTree` indexes left groups by their actual extents in a packed STR tree. Engineering `LAHilbert` uses axis refinement and orders accepted cells by Hilbert position within each level. |
| `-SplitMode` | `before` (default) splits before partitioning. `during` splits inside the assigned task before scanning. `both` runs both stages. `off` disables geometry splitting. |
| `-SplitThreshold`, `-ComputeSplitThreshold` | The first defaults to 1024 vertices. The second inherits it unless supplied. Use a lower second threshold to refine complex pieces locally. |
| `-PrePartitionSplitMaxDepth`, `-PrePartitionSplitMaxFragments` | Limit each split invocation to depth 8 and 512 fragments by default. |
| `-WorkingSetMode` | `auto` and `disk-hybrid` persist distributed intermediates on Spark local disks. `memory` uses serialized memory with disk spill. |

#### Choosing the partition threshold

For all four engineering strategies, the dispatch window is the total worker
heap times `-PartitionSafetyFraction` times `spark.memory.fraction` (default
`0.6`). Divide the window by the total worker core count and round down to
whole bytes to get the per-core budget. Local mode uses one driver heap and
the worker threads in the running Spark master. Standalone uses the executor
heap, cores and instance count. The storage fraction is not applied again.

Start with **60–80% of the per-core budget**. Omit `-PartitionThreshold` to
use 70%. Values outside this range are accepted if positive and strictly
below the per-core budget. Equality or excess stops the run before partitioning.
The effective threshold also respects any smaller job or dispatch limit.
`-JobMemoryBudgetRatio` applies to job packing only. An explicit
`sj.execution.job.memoryBudget` caps both jobs and dispatch within the window.

For example, two 2 GiB executors with six cores each give a per-core budget
of 163.84 MiB at safety 0.8. The default is about 114.69 MiB. To set a
threshold explicitly on this cluster, use `-PartitionThreshold 128m`.
With `-PartitionSafetyFraction 0.7` the budget becomes 143.36 MiB and
`-PartitionThreshold 100m` is within the recommended range. A 256 MiB
threshold requires a per-core budget greater than 256 MiB.

Quadtree, KDTree, RTree and LAHilbert use the same rule after initial routing.
An effective cell splits only when its combined left and right estimated load
exceeds the effective byte threshold. Equality fits. Every routed copy counts
its WKB length, estimated geometry heap and 96 bytes of record overhead.
Direct PostGIS writes also count the source key and attributes.
Feature counts contribute to CI scoring. The R-tree directory fanout controls
lookups only. Neither sets a limit on the number of features in a leaf.
The driver checks the final profiles and reports `maxLeafBytes` and
`thresholdBytes` before job planning. Use `-InitialOrder 0` to start at one
cell when inspecting recursive splits.

The Java `KDTreePartitioner` and `STRPartitioner` also default to
`adaptive-load`. They sum the supplied feature load estimates. For coordinate
samples alone they distribute the summary size across samples, using raw
coordinate bytes when the size is unknown. The legacy `fixed-count` and
`adaptive-count` options require explicit selection through the Java API.
The engineering pipeline always checks the combined load after routing.

If a spatial split stops reducing load or reaches `-SharedMaxRefinementDepth`,
LMSJ subdivides by object or fragment ID. A single oversized pair requires
pre-splitting or a larger budget. Allow extra executor memory for local splits,
JTS operations and attribute joins. The threshold bounds estimated input load.

The engineering pipeline uses the same `ci-hybrid` score, default alpha of
`0.6`, capacity-first dynamic programming and resource-aware dispatch as the
stable profile. It uses observed vertex counts and CIB candidate estimates
without fitting coefficients. The driver plans from cell summaries while
executors retain geometry data.

### Fragment ownership and repeatable writes

Quadtree, KDTree and LAHilbert use the lower-left corner of the overlap
of the two fragment bounding boxes as a reference point. The plane sweep
passes the pair to JTS only in the cell that owns this point. Cells include
their lower edges and exclude their upper edges, except at the outer
maximum of the common extent. RTree stores each left fragment in one
anchor group and routes right fragments to matching groups. When a cell
splits into ID batches, each pair belongs to one batch.

Each hit keeps its source association without a global shuffle to
deduplicate fragment pairs. Distinct fragment pairs keep separate rows
even when their source IDs or result geometries coincide. The count-only
`Intersects` operation still counts distinct source pairs.

Parquet and PostGIS use the same identifiers. The namespace defaults to
the two input paths.

| Column | Meaning |
| --- | --- |
| `left_id`, `right_id` | Original feature keys, with the original attributes in `left_attrs` and `right_attrs`. |
| `source_pair_id` | SHA-256 of namespace, operation, SRID, output dimension and both original IDs. All pieces of one source pair share this value. |
| `left_fragment_id`, `right_fragment_id` | Local identifiers within each original feature, formatted as `before.during`. Child ordinals start at 1. A zero denotes an intact stage, e.g. `2.0` or `0.3`. An unsplit side has a null identifier. |
| `result_id` | Unique row key. Fragment rows also hash the split settings and both fragment IDs. Unsplit pairs use the source pair key directly. |

For example, 49 nonempty fragment results from one source pair yield 49
rows with one `source_pair_id` and 49 distinct `result_id` values. Group by
`source_pair_id` to trace the fragments. Combining pairwise differences can
retain areas removed by another pair. Each row answers a separate subtraction.

For repeatable writes, supply **both** `-LeftId` and `-RightId` from the first
run. Keys must be nonblank and unique within their own layer. Without these
fields generated IDs are local to a run. PostGIS and incremental Parquet writes
require explicit keys. Change `-ResultNamespace` when input geometry,
attributes or result semantics change. Keep the split settings fixed for
incremental writes. Use a fresh snapshot and destination when changing
the split policy or moving from whole-pair output to fragment output.
Changing only the spatial partitioner preserves the keys.

Parquet is the default sink. Each row contains the identifiers above,
`operation`, JSON strings `left_attrs` and `right_attrs`,
integer `srid`, boolean `is_empty` and binary 2D `wkb`. Existing output
directories are protected against overwrite. To write only previously unseen
IDs, reuse the parameters above and supply a previous Parquet dataset.

```powershell
.\scripts\run_full_pipeline.ps1 @overlay `
    -ExistingResults 'D:\results\batch01' -OutputPath 'D:\results\batch02'
```

Spark reads the prior `result_id` column and performs a distributed left
anti join. A full replay produces an empty delta. For subsequent runs, include
all prior batches in the reference dataset. Serialize writers for the same
snapshot because concurrent file jobs can read the same set of existing IDs.

### Configure a deployment

Use a separate copy of [`config/`](config/) on the submission host. Pass its
directory with `-ConfigDir` (PowerShell) or `--config-dir` (Java). Without
this option the existing launch defaults apply, including Parquet output.
The example directory opts into PostGIS. Edit the deployment copy before use.

| File | Settings |
| --- | --- |
| [resources.properties](config/resources.properties) | Spark heap sizes, cores, executor count, memory fraction and parallelism. |
| [algorithm.properties](config/algorithm.properties) | Partition and job budgets, scheduling, overlay operation, split policy and filtering. |
| [postgis.properties](config/postgis.properties) | Destination, ID fields, optional database endpoint and user, transaction limits and write mode. |

Use UTF-8, one `key=value` per line. Lines starting with `#` are comments.
The files load in the order above. Explicit application arguments override
file values. Omit the optional PostGIS file for a file-only deployment and
supply an output path. Keep private deployment copies outside this repository.

### Write to PostGIS

Create the target table in a database with PostGIS enabled. Substitute your
schema and table for `public.overlay` in both the DDL and the configuration.

```sql
CREATE TABLE public.overlay (
    result_id text PRIMARY KEY,
    operation text NOT NULL,
    left_id text,
    right_id text,
    source_pair_id text,
    left_fragment_id text,
    right_fragment_id text,
    left_attrs jsonb,
    right_attrs jsonb,
    geom geometry NOT NULL
);
CREATE INDEX ON public.overlay (source_pair_id);
```

For an existing table, add the three nullable text columns before writing.
Older rows will retain nulls in these columns.

```sql
ALTER TABLE public.overlay
    ADD COLUMN IF NOT EXISTS source_pair_id text,
    ADD COLUMN IF NOT EXISTS left_fragment_id text,
    ADD COLUMN IF NOT EXISTS right_fragment_id text;
```

Set `LMSJ_PG_PASSWORD` through your deployment's secret manager or worker
environment. In local mode the launching shell supplies it. In standalone
mode the executor processes need access to it. Do not put passwords in
properties, the command line or a JDBC URL.

Use one of these endpoint configurations on the target deployment.

- Set `postgis-host` and `postgis-database` together. Optionally set
  `postgis-port` (default 5432) and `postgis-user`.
- Leave the host, database and port unset to use `LMSJ_PG_URL` on each worker.
  This also supports JDBC options such as TLS. The worker's `LMSJ_PG_USER`
  supplies the username when `postgis-user` is omitted. All executors must use
  the same target.

Use lowercase `schema.table` for `output-path`. A worker checks that the
table exists before the scan. Writers check the database name. Completion
reports the database, table, emitted row count and SRID, for example
`Overlay output: postgis database=gis table=public.overlay rows=42 srid=4326`.

| PowerShell | Configuration key or Java flag without `--` | Default |
| --- | --- | --- |
| `-PostgisHost`, `-PostgisPort` | `postgis-host`, `postgis-port` | Worker URL or explicit host with port 5432 |
| `-PostgisDatabase`, `-PostgisUser` | `postgis-database`, `postgis-user` | Worker settings |
| `-PostgisTable` (alias for `-OutputPath`) | `output-path` | Required |
| `-PostgisWriteMode` | `postgis-write-mode` | `partition` |
| `-PostgisBatchRows` | `postgis-batch-rows` | 500 |
| `-PostgisBatchBytes` | `postgis-batch-bytes` | `2m` (2 MiB) |
| `-PostgisConnectionsPerExecutor` | `postgis-connections-per-executor` | 1 |

In PowerShell, use the sample inputs defined in the Parquet section, with
a local copy of the configuration and the PostgreSQL JDBC driver.

```powershell
.\scripts\run_full_pipeline.ps1 -ConfigDir 'D:\deploy\lmsj' `
    -LeftPath $overlay.LeftPath -RightPath $overlay.RightPath `
    -Format 'wkt(geometry)' -SkipHeader -JdbcJar 'D:\drivers\postgresql.jar' `
    -PostgisHost db.example.org -PostgisPort 5432 -PostgisDatabase gis `
    -PostgisUser overlay_writer -PostgisTable public.overlay `
    -PostgisBatchRows 500 -PostgisBatchBytes 2m -PostgisConnectionsPerExecutor 2
```

On Linux with Spark standalone, use the same files. Supply the master and
input paths for your environment. Pass the Spark resource settings to
`spark-submit` as well so they apply before the driver starts. Set total
executor cores to the configured instance count times the cores per executor.

```bash
cfg=/etc/lmsj
spark-submit --class cn.edu.whu.spatialJoin.examples.FullPipelineExample \
  --master "$SPARK_MASTER" --properties-file "$cfg/resources.properties" \
  --total-executor-cores 12 --jars "$POSTGRES_JDBC_JAR" \
  target/LMSJ-1.0-SNAPSHOT.jar --mode=standalone --master="$SPARK_MASTER" \
  --config-dir="$cfg" --left="$LEFT_PATH" --right="$RIGHT_PATH" \
  '--format=wkt(geometry)' --skipheader=true --output-path=public.overlay
```

**Partition mode** encodes and writes results within each scheduled spatial
partition. It carries the source keys and JSON attributes with routed pieces.
Their estimated memory is included in the partition load. This path avoids
caching hits, joining attributes twice and counting the entire output before
the first write. **Deferred mode** keeps those steps and writes the resulting
DataFrame. It can reduce replication of large source attributes.

Both modes share a connection limit per executor JVM across concurrent
jobs. Empty partitions open no write connection. Slow commits block the
writer. Allow enough PostgreSQL connections for the number of executors
times the per-executor limit, plus other applications.

The writer commits when the row limit is reached, before adding a row
that would exceed the byte limit, or at the end of a partition. Payload
size includes WKB, UTF-8 text including JSON, and the four-byte SRID.
Protocol and JVM overhead are additional. A single oversized row is
committed alone. Use smaller batches to reduce buffered data.

Batches commit independently. Readers may see a partial snapshot while a
run is active or after failure. Retry with the same stable IDs, input snapshot,
namespace, split settings and destination. `ON CONFLICT (result_id) DO NOTHING`
keeps committed rows. The reported count includes replayed rows skipped by
PostgreSQL. Publish a snapshot only after the full run succeeds.

### Merge completed intersections

Run [merge_intersections.sql](scripts/merge_intersections.sql) with `psql`
in the database reported by the writer. Use a completed source table with a
single input snapshot and split policy, and choose a fresh target name.

```bash
psql -X -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" \
  -v source_schema=public -v source_table=overlay \
  -v target_schema=public -v target_table=overlay_intersections \
  -v low_memory=false -f scripts/merge_intersections.sql
```

The script creates a new table with one row per original pair, attributes,
nonempty fragment count, merged geometry and a GiST index. It leaves the
source intact and refuses to overwrite an existing target. It skips empty
geometries, missing pair IDs and non-intersection operations. The default
uses [ST_Union](https://postgis.net/docs/ST_Union.html). Use `low_memory=true`
to trade CPU time for lower aggregation memory with
[ST_MemUnion](https://postgis.net/docs/ST_MemUnion.html). The script reports
the database and target table after committing.

To add GeoJSON, Shapefile or another database, implement
`cn.edu.whu.spatialJoin.io.OverlaySink` with `format` and
`write(data: DataFrame, destination: String)`. Register the implementation
in `META-INF/services/cn.edu.whu.spatialJoin.io.OverlaySink`, put the provider
on the Spark classpath and select its name with `-OutputFormat`.

## Stable execution profile

Both example methods apply the same reproducible profile before user overrides:

1. LAHilbert partitions use a `128m` upper load threshold, safety fraction `0.8`,
   object-center-offset-axis-load refinement, aggregate-MBR pruning, effective
   pruning, grid-directory routing, and unlimited refinement depth.
2. Geometries with more than `256` vertices enter pre-partition splitting, with
   at most `512` fragments and recursion depth `8`.
3. Null, empty, and invalid geometries are filtered before summaries and
   partition construction; effective profiles then use `ci-hybrid` intensity
   with `alpha=0.6`.
4. `JobPlanner` sorts effective partitions by the selected intensity and applies
   capacity-first dynamic programming. It minimizes the number of task units first
   and total within-unit intensity SSE second; every unit contains at most `12`
   partitions and uses at most `0.8` of the global execution-memory budget.
5. `JobDispatcher` uses resource-aware concurrent execution with a six-thread
   pool and at most six active jobs.
6. Partition-local execution uses the binary MBR filter, automatic plane-sweep
   axis selection, exact geometry refinement, and deterministic duplicate
   avoidance.

Local and standalone modes therefore share the same read, split, partition,
profile, planning, dispatch, and local-join chain. Their only intended
difference is the Spark master and resource placement.

### CI metric and complexity coefficients

The stable `ci-hybrid` path computes partition intensity from normalized total
feature count and normalized CIB-candidate average vertex complexity. The fitted
coefficients in `SizeFunctions` are not inputs to this final CI value. Exact
binary complexity is still collected in the partition profile to preserve the
same preparation dataflow and to support the optional `sizefunction` and
`candidate-avg-complexity` modes; changing those coefficients does not change a
`ci-hybrid` run's task-unit intensity.

## Result summary

After a successful run, the example prints the selected algorithm and predicate,
left/right feature counts, effective partition count, planned job count, and the
matched-pair count or geometry output row count. Spark logs and the Spark Web UI provide task-level and
executor-level details during execution.
