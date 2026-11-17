param(
    [ValidateRange(1, 16)][int]$Workers = 8,
    [ValidateRange(8, 256)][int]$ChunkMiB = 128,
    [ValidateRange(1, 256)][int]$RangesPerBatch = 32,
    [switch]$IncludePartial
)

$options = @('run', '--workers', "$Workers", '--chunk-mib', "$ChunkMiB", '--ranges-per-batch', "$RangesPerBatch", '--verify-batches', '10')
if ($IncludePartial) {
    $options += '--include-partial'
}

& python -X utf8 -B -u (Join-Path $PSScriptRoot 'pipeline.py') @options
exit $LASTEXITCODE
