param(
    [ValidateSet('Local', 'Standalone')]
    [string]$Mode = 'Local',

    [Parameter(Mandatory = $true)]
    [string]$LeftPath,

    [Parameter(Mandatory = $true)]
    [string]$RightPath,

    [string]$ConfigDir,
    [double]$SparkMemoryFraction = 0.6,
    [string]$Format = 'auto',
    [string]$LeftFormat = '',
    [string]$RightFormat = '',
    [string]$Master = 'spark://localhost:7077',
    [string]$LocalThreads = '*',
    [string]$DriverMemory = '2g',
    [string]$ExecutorMemory = '2g',
    [int]$ExecutorCores = 6,
    [int]$ExecutorInstances = 2,
    [int]$DefaultParallelism = 30,
    [int]$ShufflePartitions = 50,
    [ValidateSet('FIFO', 'FAIR')]
    [string]$SchedulerMode = 'FAIR',
    [string]$LocalityWait = '0s',

    [Alias('PartitionSize')]
    [string]$PartitionThreshold = '128m',
    [ValidateSet('Intersects', 'Intersection', 'Difference', 'Symmetric-Difference')]
    [string]$Operation = 'Intersects',
    [ValidateSet('Quadtree', 'KDTree', 'RTree', 'LAHilbert')]
    [string]$PartitionStrategy = 'Quadtree',
    [ValidateSet(2, 4)]
    [int]$InitialOrderBase = 2,
    [string]$InitialOrder = 'auto',
    [int]$MaxInitialOrder = 8,
    [int]$MaxInitialCells = 65536,
    [ValidateSet('before', 'during', 'both', 'off')]
    [string]$SplitMode = 'before',
    [int]$ComputeSplitThreshold,
    [Alias('PostgisTable')]
    [string]$OutputPath,
    [string]$OutputFormat = 'Parquet',
    [string]$LeftId,
    [string]$RightId,
    [string]$ResultNamespace,
    [string]$ExistingResults,
    [int]$Srid,
    [ValidateRange(-1, 2)]
    [int]$OutputDimension = -1,
    [switch]$KeepEmptyGeometry,
    [string]$JdbcJar,
    [string]$PostgisHost,
    [ValidateRange(1, 65535)]
    [int]$PostgisPort = 5432,
    [string]$PostgisDatabase,
    [string]$PostgisUser,
    [ValidateSet('partition', 'deferred')]
    [string]$PostgisWriteMode = 'partition',
    [ValidateRange(1, 2147483647)]
    [int]$PostgisBatchRows = 500,
    [string]$PostgisBatchBytes = '2m',
    [ValidateRange(1, 2147483647)]
    [int]$PostgisConnectionsPerExecutor = 1,
    [double]$PartitionSafetyFraction = 0.8,
    [ValidateSet('exact-binary', 'balanced', 'fast')]
    [string]$ComplexityMode = 'exact-binary',
    [ValidateSet('ci-hybrid', 'candidate-avg-complexity', 'sizefunction')]
    [string]$PartitionIntensityMode = 'ci-hybrid',
    [double]$PartitionIntensityCiAlpha = 0.6,
    [int]$SplitThreshold = 256,
    [bool]$PrePartitionSplitEnabled = $true,
    [int]$PrePartitionSplitMaxFragments = 512,
    [int]$PrePartitionSplitMaxDepth = 8,
    [double]$InputSampleFraction = 1.0,
    [long]$InputSampleSeed = 2026052501,
    [ValidateSet('adaptive-axis-load', 'object-center-offset-axis-load', 'equal-quadtree-count', 'equal-quadtree-load')]
    [string]$RefinementStrategy = 'object-center-offset-axis-load',
    [bool]$RecursiveAggregateMbrPruningEnabled = $true,
    [bool]$RefinementEffectivePruningEnabled = $true,
    [ValidateSet('linear', 'grid-directory', 'validate')]
    [string]$PartitionRoutingMode = 'grid-directory',
    [int]$SharedMaxRefinementDepth = -1,

    [ValidateSet('auto', 'memory', 'disk-hybrid')]
    [string]$WorkingSetMode = 'auto',

    [ValidateSet('concurrent', 'sequential')]
    [string]$ExecutionMode = 'concurrent',

    [int]$ThreadPoolSize = 6,
    [int]$MaxConcurrentJobs = 6,
    [int]$MaxPartitionsPerJob = 12,
    [double]$JobMemoryBudgetRatio = 0.8,
    [string]$DiskMaterializationBasePath = 'D:/sj_temp',
    [string]$Separator = '',
    [switch]$SkipHeader,
    [string]$LogLevel = 'WARN',
    [string[]]$ExtraOption = @(),
    [switch]$Build,
    [string]$SparkHome = $env:SPARK_HOME
)

$ErrorActionPreference = 'Stop'
if ($ConfigDir) {
    # Bind file values through this script's typed parameters and validation rules.
    $keys = @{
        'spark.driver.memory'='DriverMemory'; 'spark.executor.memory'='ExecutorMemory'
        'spark.executor.instances'='ExecutorInstances'; 'spark.executor.cores'='ExecutorCores'
        'spark.memory.fraction'='SparkMemoryFraction'; 'spark.default.parallelism'='DefaultParallelism'
        'spark.sql.shuffle.partitions'='ShufflePartitions'; 'spark.scheduler.mode'='SchedulerMode'
        'spark.locality.wait'='LocalityWait'; 'lahilbert.memory.safetyFraction'='PartitionSafetyFraction'
        'partition-size'='PartitionThreshold'; 'sj.execution.maxPartitionsPerJob'='MaxPartitionsPerJob'
        'sj.execution.job.memoryBudgetRatio'='JobMemoryBudgetRatio'
        'sj.execution.partitionIntensity.ciAlpha'='PartitionIntensityCiAlpha'
    }
    foreach ($key in @('execution-mode','thread-pool-size','max-concurrent-jobs',
        'operation','partition-strategy','initial-order-base','initial-order','max-initial-order',
        'max-initial-cells','split-mode','split-threshold','compute-split-threshold','output-dimension',
        'keep-empty-geometry','output-format','output-path','left-id','right-id','result-namespace',
        'srid','postgis-host','postgis-port','postgis-database','postgis-user','postgis-write-mode',
        'postgis-batch-rows','postgis-batch-bytes','postgis-connections-per-executor')) {
        $keys[$key] = $key.Replace('-', '')
    }
    $keys['working-set'] = 'WorkingSetMode'
    $settings = @{}
    foreach ($name in @('resources.properties','algorithm.properties','postgis.properties')) {
        $file = Join-Path $ConfigDir $name
        if ($name -eq 'postgis.properties' -and !(Test-Path -LiteralPath $file)) { continue }
        foreach ($line in (Get-Content -LiteralPath $file -Encoding UTF8)) {
            if (!$line.Trim() -or $line.Trim().StartsWith('#')) { continue }
            $key, $value = $line -split '=', 2
            $paramName = $keys[$key.Trim()]
            if (!$paramName -or [string]::IsNullOrWhiteSpace($value)) { throw "Invalid option '$key' in $file" }
            $settings[$paramName] = if ($paramName -eq 'KeepEmptyGeometry') { [bool]::Parse($value) } else { $value.Trim() }
        }
    }
    foreach ($key in $PSBoundParameters.Keys) {
        if ($key -ne 'ConfigDir') { $settings[$key] = $PSBoundParameters[$key] }
    }
    & $PSCommandPath @settings
    return
}
$engineeringKeys = @('Operation','PartitionStrategy','InitialOrderBase','InitialOrder','MaxInitialOrder',
    'MaxInitialCells','SplitMode','ComputeSplitThreshold','OutputPath','OutputFormat','LeftId','RightId',
    'ResultNamespace','ExistingResults','Srid','OutputDimension','KeepEmptyGeometry','JdbcJar',
    'PostgisHost','PostgisPort','PostgisDatabase','PostgisUser','PostgisWriteMode',
    'PostgisBatchRows','PostgisBatchBytes','PostgisConnectionsPerExecutor')
$engineering = $false
foreach ($key in $engineeringKeys) {
    if ($PSBoundParameters.ContainsKey($key)) { $engineering = $true }
}
if ($engineering) {
    if (!$PSBoundParameters.ContainsKey('SplitThreshold')) { $SplitThreshold = 1024 }
    if (!$PSBoundParameters.ContainsKey('SplitMode') -and !$PrePartitionSplitEnabled) { $SplitMode = 'off' }
    if ($Operation -ne 'Intersects' -and !$OutputPath) { throw 'Overlay requires -OutputPath' }
    if ($Operation -eq 'Intersects' -and $OutputPath) { throw 'Intersects is count-only. Use -Operation Intersection for geometry.' }
}
$projectRoot = Split-Path -Parent $PSScriptRoot
$jarPath = Join-Path $projectRoot 'target\LMSJ-1.0-SNAPSHOT.jar'

if ($Build -or -not (Test-Path -LiteralPath $jarPath)) {
    Push-Location $projectRoot
    try {
        & mvn package
        if ($LASTEXITCODE -ne 0) {
            throw "Maven build failed with exit code $LASTEXITCODE"
        }
    }
    finally {
        Pop-Location
    }
}

$sparkSubmit = $null
if ($SparkHome) {
    $candidate = Join-Path $SparkHome 'bin\spark-submit.cmd'
    if (Test-Path -LiteralPath $candidate) {
        $sparkSubmit = $candidate
    }
}
if (-not $sparkSubmit) {
    $command = Get-Command spark-submit.cmd -ErrorAction SilentlyContinue
    if (-not $command) {
        $command = Get-Command spark-submit -ErrorAction SilentlyContinue
    }
    if ($command) {
        $sparkSubmit = $command.Source
    }
}
if (-not $sparkSubmit) {
    throw 'spark-submit was not found. Set SPARK_HOME or pass -SparkHome.'
}

if (-not $LeftFormat) {
    $LeftFormat = $Format
}
if (-not $RightFormat) {
    $RightFormat = $Format
}

if ($Mode -eq 'Local') {
    $sparkMaster = "local[$LocalThreads]"
}
else {
    if (-not $Master.StartsWith('spark://')) {
        throw 'Standalone mode requires -Master spark://<master-host>:<master-port>.'
    }
    $sparkMaster = $Master
}

$submitArgs = @(
    '--class', 'cn.edu.whu.spatialJoin.examples.FullPipelineExample',
    '--master', $sparkMaster,
    '--driver-memory', $DriverMemory,
    '--conf', 'spark.serializer=org.apache.spark.serializer.KryoSerializer',
    '--conf', 'spark.kryoserializer.buffer=64m',
    '--conf', 'spark.kryoserializer.buffer.max=512m',
    '--conf', "spark.default.parallelism=$DefaultParallelism",
    '--conf', "spark.sql.shuffle.partitions=$ShufflePartitions",
    '--conf', "spark.scheduler.mode=$SchedulerMode",
    '--conf', "spark.locality.wait=$LocalityWait"
)

if ($PSBoundParameters.ContainsKey('SparkMemoryFraction')) {
    $submitArgs += @('--conf', "spark.memory.fraction=$SparkMemoryFraction")
}
if ($JdbcJar) {
    $submitArgs += @('--jars', $JdbcJar)
}
if ($SchedulerMode -eq 'FAIR') {
    $fairSchedulerFile = Join-Path $projectRoot 'src\main\resources\fairscheduler.xml'
    $submitArgs += @('--conf', "spark.scheduler.allocation.file=$fairSchedulerFile")
}

if ($Mode -eq 'Standalone') {
    $totalExecutorCores = $ExecutorCores * $ExecutorInstances
    $submitArgs += @(
        '--executor-memory', $ExecutorMemory,
        '--executor-cores', $ExecutorCores,
        '--total-executor-cores', $totalExecutorCores,
        '--conf', "spark.executor.instances=$ExecutorInstances"
    )
}

$appArgs = @(
    "--mode=$($Mode.ToLowerInvariant())",
    "--master=$sparkMaster",
    "--left=$LeftPath",
    "--right=$RightPath",
    "--left-format=$LeftFormat",
    "--right-format=$RightFormat",
    "--lahilbert.memory.safetyFraction=$PartitionSafetyFraction",
    "--sj.execution.complexity.mode=$ComplexityMode",
    "--sj.execution.partitionIntensityMode=$PartitionIntensityMode",
    "--sj.execution.partitionIntensity.ciAlpha=$PartitionIntensityCiAlpha",
    "--sj.join.simplification.threshold=$SplitThreshold",
    "--sj.join.prePartitionSplit.enabled=$($PrePartitionSplitEnabled.ToString().ToLowerInvariant())",
    "--sj.join.prePartitionSplit.maxFragments=$PrePartitionSplitMaxFragments",
    "--sj.join.prePartitionSplit.maxDepth=$PrePartitionSplitMaxDepth",
    "--sj.input.sample.fraction=$InputSampleFraction",
    "--sj.input.sample.seed=$InputSampleSeed",
    '--sj.execution.filterInvalidGeometriesEarly=true',
    "--lahilbert.refine.strategy=$RefinementStrategy",
    "--lahilbert.refine.aggregateMbrPruning.enabled=$($RecursiveAggregateMbrPruningEnabled.ToString().ToLowerInvariant())",
    "--lahilbert.refine.effectivePruning.enabled=$($RefinementEffectivePruningEnabled.ToString().ToLowerInvariant())",
    "--lahilbert.partitionRouting.mode=$PartitionRoutingMode",
    "--lahilbert.refine.maxDepth=$SharedMaxRefinementDepth",
    "--kdtree.refine.maxDepth=$SharedMaxRefinementDepth",
    "--str.refine.maxDepth=$SharedMaxRefinementDepth",
    "--working-set=$WorkingSetMode",
    "--execution-mode=$ExecutionMode",
    "--thread-pool-size=$ThreadPoolSize",
    "--max-concurrent-jobs=$MaxConcurrentJobs",
    "--sj.execution.maxPartitionsPerJob=$MaxPartitionsPerJob",
    "--sj.execution.job.memoryBudgetRatio=$JobMemoryBudgetRatio",
    '--sj.execution.partitionRefinementLoadEstimateMode=materialized-geometry',
    '--sj.execution.partitionLoadEstimateMode=conservative-heap',
    '--sj.execution.objectPairDedup.mode=none',
    '--sj.execution.objectPairDedup.countInComputeTime=false',
    "--sj.execution.disk.basePath=$DiskMaterializationBasePath",
    "--spark.driver.memory=$DriverMemory",
    "--spark.executor.memory=$ExecutorMemory",
    "--spark.executor.cores=$ExecutorCores",
    "--spark.executor.instances=$ExecutorInstances",
    "--spark.default.parallelism=$DefaultParallelism",
    "--spark.sql.shuffle.partitions=$ShufflePartitions",
    "--spark.scheduler.mode=$SchedulerMode",
    "--spark.locality.wait=$LocalityWait",
    "--log-level=$LogLevel"
)

if ($PSBoundParameters.ContainsKey('SparkMemoryFraction')) {
    $appArgs += "--spark.memory.fraction=$SparkMemoryFraction"
}
if (!$engineering -or $PSBoundParameters.ContainsKey('PartitionThreshold')) {
    $appArgs += @("--partition-size=$PartitionThreshold", "--lahilbert.partition.bytes=$PartitionThreshold")
}
if ($engineering) {
    if ($Mode -eq 'Local') { $appArgs += "--local-threads=$LocalThreads" }
    $appArgs += @(
        "--operation=$Operation", "--partition-strategy=$PartitionStrategy",
        "--initial-order-base=$InitialOrderBase", "--initial-order=$InitialOrder",
        "--max-initial-order=$MaxInitialOrder", "--max-initial-cells=$MaxInitialCells",
        "--split-mode=$SplitMode", "--output-format=$OutputFormat", "--output-dimension=$OutputDimension",
        "--keep-empty-geometry=$($KeepEmptyGeometry.IsPresent.ToString().ToLowerInvariant())"
    )
    if ($OutputPath) { $appArgs += "--output-path=$OutputPath" }
    if ($OutputFormat -eq 'PostGIS') {
        if ($PostgisHost -or $PostgisDatabase -or $PSBoundParameters.ContainsKey('PostgisPort')) {
            if (!$PostgisHost -or !$PostgisDatabase) { throw 'Provide both -PostgisHost and -PostgisDatabase.' }
            $appArgs += @("--postgis-host=$PostgisHost", "--postgis-port=$PostgisPort", "--postgis-database=$PostgisDatabase")
        }
        if ($PostgisUser) { $appArgs += "--postgis-user=$PostgisUser" }
        $appArgs += @("--postgis-write-mode=$PostgisWriteMode", "--postgis-batch-rows=$PostgisBatchRows",
            "--postgis-batch-bytes=$PostgisBatchBytes", "--postgis-connections-per-executor=$PostgisConnectionsPerExecutor")
    }
    if ($LeftId) { $appArgs += "--left-id=$LeftId" }
    if ($RightId) { $appArgs += "--right-id=$RightId" }
    if ($ResultNamespace) { $appArgs += "--result-namespace=$ResultNamespace" }
    if ($ExistingResults) { $appArgs += "--existing-results=$ExistingResults" }
    if ($PSBoundParameters.ContainsKey('Srid')) { $appArgs += "--srid=$Srid" }
    if ($PSBoundParameters.ContainsKey('ComputeSplitThreshold')) {
        $appArgs += "--compute-split-threshold=$ComputeSplitThreshold"
    }
}
if ($Separator) {
    $appArgs += "--separator=$Separator"
}
if ($SkipHeader) {
    $appArgs += '--skipheader=true'
}
foreach ($option in $ExtraOption) {
    if ($option) {
        $appArgs += $option
    }
}

Write-Host "Running LMSJ in $Mode mode with master $sparkMaster"
& $sparkSubmit @submitArgs $jarPath @appArgs
if ($LASTEXITCODE -ne 0) {
    throw "LMSJ execution failed with exit code $LASTEXITCODE"
}
