[CmdletBinding()]
param(
    [string]$DdlPath = (Join-Path $PSScriptRoot 'db_structure.sql'),
    [string]$RouteConfigPath = (Join-Path $PSScriptRoot '..\config\mysql-shards-to-postgres18-wms.yaml'),
    [string]$MySqlOutputPath = (Join-Path $PSScriptRoot 'sink_indexes_mysql.sql'),
    [string]$PostgresOutputPath = (Join-Path $PSScriptRoot 'sink_indexes_postgresql.sql'),
    [string]$TargetSchema = 'StoreServerHaV2'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Unquote-YamlScalar([string]$Value) {
    $value = $Value.Trim()
    if ($value.Length -ge 2) {
        if (($value.StartsWith("'") -and $value.EndsWith("'")) -or
            ($value.StartsWith('"') -and $value.EndsWith('"'))) {
            return $value.Substring(1, $value.Length - 2)
        }
    }
    return $value
}

function Get-RouteDefinitions([string]$Path, [string]$Schema) {
    $routes = [System.Collections.Generic.List[object]]::new()
    $source = $null
    $inRoute = $false

    foreach ($line in [System.IO.File]::ReadAllLines((Resolve-Path -LiteralPath $Path))) {
        if ($line -match '^route:\s*$') {
            $inRoute = $true
            continue
        }
        if ($inRoute -and $line -match '^[A-Za-z][A-Za-z0-9_-]*:\s*$') {
            break
        }
        if (-not $inRoute) {
            continue
        }
        if ($line -match '^  - source-table:\s*(.+)$') {
            $source = Unquote-YamlScalar $Matches[1]
            continue
        }
        if ($null -ne $source -and $line -match '^    sink-table:\s*([^\s#]+)') {
            $sinkTable = Unquote-YamlScalar $Matches[1]
            $prefix = $Schema + '.'
            if (-not $sinkTable.StartsWith($prefix, [System.StringComparison]::Ordinal)) {
                throw "Unexpected sink table '$sinkTable'; expected schema '$Schema'."
            }
            $routes.Add([pscustomobject]@{
                SourceExpression = $source
                TargetTable = $sinkTable.Substring($prefix.Length)
            })
            $source = $null
        }
    }

    if ($routes.Count -eq 0) {
        throw "No route definitions found in $Path."
    }
    return $routes
}

function Get-SourceTables([string]$Path) {
    $sql = [System.IO.File]::ReadAllText((Resolve-Path -LiteralPath $Path))
    $pattern = [regex]::new(
        '(?ms)^CREATE TABLE `(?<name>[^`]+)` \(\r?\n(?<body>.*?)^\) ENGINE=')
    $tables = @{}

    foreach ($match in $pattern.Matches($sql)) {
        $name = $match.Groups['name'].Value
        $body = $match.Groups['body'].Value
        $columns = [System.Collections.Generic.HashSet[string]]::new(
            [System.StringComparer]::OrdinalIgnoreCase)
        $indexes = [System.Collections.Generic.List[object]]::new()

        foreach ($line in ($body -split '\r?\n')) {
            $trimmed = $line.Trim().TrimEnd(',')
            if ($trimmed -match '^`(?<column>[^`]+)`\s+') {
                [void]$columns.Add($Matches['column'])
                continue
            }
            if ($trimmed -notmatch '^(?<unique>UNIQUE\s+)?KEY\s+`(?<name>[^`]+)`\s*\((?<columns>.+)\)(?:\s+USING\s+\w+)?(?:\s+COMMENT\s+.+)?$') {
                continue
            }

            $indexColumns = [System.Collections.Generic.List[string]]::new()
            foreach ($columnMatch in [regex]::Matches(
                    $Matches['columns'],
                    '`(?<name>[^`]+)`(?:\(\d+\))?(?:\s+(?<order>ASC|DESC))?')) {
                $column = $columnMatch.Groups['name'].Value
                $order = $columnMatch.Groups['order'].Value.ToUpperInvariant()
                $indexColumns.Add($(if ($order) { "$column $order" } else { $column }))
            }
            if ($indexColumns.Count -eq 0) {
                throw "Could not parse index '$($Matches['name'])' on source table '$name'."
            }

            $indexes.Add([pscustomobject]@{
                Name = $Matches['name']
                Unique = [bool]$Matches['unique']
                Columns = [string[]]$indexColumns
            })
        }

        $tables[$name] = [pscustomobject]@{
            Name = $name
            Columns = $columns
            Indexes = $indexes
        }
    }

    if ($tables.Count -eq 0) {
        throw "No CREATE TABLE statements found in $Path."
    }
    return $tables
}

function Test-RoutePattern([string]$TableName, [string]$Pattern) {
    $pattern = $Pattern.Trim() -replace '^StoreServer\.',''
    $containsRegex = $pattern -match '[\[\]\(\)\+\|]'
    if ($containsRegex) {
        return $TableName -match ('^(?:' + $pattern + ')$')
    }
    return $TableName.Equals($pattern, [System.StringComparison]::Ordinal)
}

function Get-ColumnName([string]$ColumnSpec) {
    return ($ColumnSpec -replace '\s+(ASC|DESC)$','')
}

function Get-IndexSignature([bool]$Unique, [string[]]$Columns) {
    return ($(if ($Unique) { 'U|' } else { 'N|' })) +
        (($Columns | ForEach-Object { $_.ToLowerInvariant() }) -join '|')
}

function Add-TargetIndex(
    [object]$Target,
    [string[]]$Columns,
    [bool]$Unique,
    [string]$Origin,
    [bool]$DowngradedFromUnique = $false
) {
    foreach ($columnSpec in $Columns) {
        $column = Get-ColumnName $columnSpec
        if (-not $Target.Columns.Contains($column)) {
            throw "Target '$($Target.Name)' does not contain indexed column '$column' ($Origin)."
        }
    }

    $signature = Get-IndexSignature $Unique $Columns
    if ($Target.IndexSignatures.Add($signature)) {
        $Target.Indexes.Add([pscustomobject]@{
            Columns = $Columns
            Unique = $Unique
            Origin = $Origin
            DowngradedFromUnique = $DowngradedFromUnique
        })
    }
}

function Get-StableIndexName([string]$Table, [string[]]$Columns, [bool]$Unique) {
    $prefix = if ($Unique) { 'uq' } else { 'idx' }
    $columnPart = ($Columns | ForEach-Object {
        (Get-ColumnName $_).ToLowerInvariant()
    }) -join '_'
    $raw = (($prefix + '_' + $Table.ToLowerInvariant() + '_' + $columnPart) -replace '[^a-z0-9_]', '_')
    $raw = ($raw -replace '_+', '_').Trim('_')
    if ($raw.Length -le 63) {
        return $raw
    }

    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $hashBytes = $sha.ComputeHash([System.Text.Encoding]::UTF8.GetBytes($raw))
    } finally {
        $sha.Dispose()
    }
    $hash = ([System.BitConverter]::ToString($hashBytes) -replace '-','').ToLowerInvariant().Substring(0, 8)
    return $raw.Substring(0, 54).TrimEnd('_') + '_' + $hash
}

function Quote-MySqlIdentifier([string]$Identifier) {
    $tick = [char]96
    return $tick + $Identifier.Replace([string]$tick, ([string]$tick + [string]$tick)) + $tick
}

function Quote-PostgresIdentifier([string]$Identifier) {
    return '"' + $Identifier.Replace('"', '""') + '"'
}

$routes = Get-RouteDefinitions $RouteConfigPath $TargetSchema
$sourceTables = Get-SourceTables $DdlPath
$targets = [System.Collections.Generic.List[object]]::new()
$targetByName = @{}

foreach ($route in $routes) {
    $matchedNames = [System.Collections.Generic.HashSet[string]]::new(
        [System.StringComparer]::Ordinal)
    foreach ($part in $route.SourceExpression.Split(',')) {
        foreach ($tableName in $sourceTables.Keys) {
            if (Test-RoutePattern $tableName $part) {
                [void]$matchedNames.Add($tableName)
            }
        }
    }
    if ($matchedNames.Count -eq 0) {
        throw "Route for '$($route.TargetTable)' matched no table in db_structure.sql."
    }

    $columnSet = [System.Collections.Generic.HashSet[string]]::new(
        [System.StringComparer]::OrdinalIgnoreCase)
    foreach ($sourceName in $matchedNames) {
        foreach ($column in $sourceTables[$sourceName].Columns) {
            [void]$columnSet.Add($column)
        }
    }

    $target = [pscustomobject]@{
        Name = $route.TargetTable
        SourceTables = [string[]]($matchedNames | Sort-Object)
        IsMerged = $matchedNames.Count -gt 1
        Columns = $columnSet
        Indexes = [System.Collections.Generic.List[object]]::new()
        IndexSignatures = [System.Collections.Generic.HashSet[string]]::new(
            [System.StringComparer]::OrdinalIgnoreCase)
    }

    foreach ($sourceName in ($matchedNames | Sort-Object)) {
        foreach ($sourceIndex in $sourceTables[$sourceName].Indexes) {
            $effectiveUnique = $sourceIndex.Unique -and -not $target.IsMerged
            Add-TargetIndex $target $sourceIndex.Columns $effectiveUnique `
                "source:$sourceName.$($sourceIndex.Name)" `
                ($sourceIndex.Unique -and $target.IsMerged)
        }
    }

    $targets.Add($target)
    $targetByName[$target.Name] = $target
}

# Columns added by transform projections do not exist in the source dump.
$computedTargetColumns = @{
    'mem_customer_tracking' = @('outbound_id')
}
foreach ($entry in $computedTargetColumns.GetEnumerator()) {
    if (-not $targetByName.ContainsKey($entry.Key)) {
        throw "Computed-column mapping refers to unknown sink table '$($entry.Key)'."
    }
    foreach ($column in $entry.Value) {
        [void]$targetByName[$entry.Key].Columns.Add($column)
    }
}

# These indexes cover the joins and filters used by the WMS MySQL/PostgreSQL
# mapper queries. They supplement the source DDL indexes and are deduplicated by
# exact column order.
$supplementalIndexes = @(
    @{ Table='mem_customer_amaz_order_m'; Columns=@('uid','create_time'); Reason='WMS order tenant/date filter' },
    @{ Table='mem_customer_amaz_order_m'; Columns=@('uid','amaz_order_id'); Reason='WMS order/outbound correlation' },
    @{ Table='mem_customer_amaz_order_item_m'; Columns=@('uid','amaz_order_id'); Reason='WMS Amazon order-item join' },
    @{ Table='mem_customer_walmart_order_m'; Columns=@('uid','create_time'); Reason='WMS Walmart tenant/date filter' },
    @{ Table='mem_customer_walmart_order_m'; Columns=@('uid','purchase_order_id'); Reason='WMS Walmart/outbound correlation' },
    @{ Table='mem_customer_walmart_order_item_m'; Columns=@('uid','purchase_order_id'); Reason='WMS Walmart order-item join' },
    @{ Table='mem_customer_ship_station_order'; Columns=@('uid','create_time'); Reason='WMS ShipStation tenant/date filter' },
    @{ Table='mem_customer_ship_station_order'; Columns=@('uid','order_no'); Reason='WMS ShipStation/outbound correlation' },
    @{ Table='mem_customer_ship_station_order_item'; Columns=@('uid','order_id'); Reason='WMS ShipStation order-item join' },
    @{ Table='mem_customer_best_buy_order'; Columns=@('uid','create_time'); Reason='WMS BestBuy tenant/date filter' },
    @{ Table='mem_customer_best_buy_order'; Columns=@('uid','order_no'); Reason='WMS BestBuy/outbound correlation' },
    @{ Table='mem_customer_best_buy_order_item'; Columns=@('uid','order_id'); Reason='WMS BestBuy order-item join' },
    @{ Table='mem_customer_amaz_order_item_gift'; Columns=@('uid','id'); Reason='WMS Amazon gift join' },
    @{ Table='mem_customer_walmart_order_item_gift'; Columns=@('uid','id'); Reason='WMS Walmart gift join' },
    @{ Table='mem_customer_ship_station_order_item_gift'; Columns=@('uid','id'); Reason='WMS ShipStation gift join' },
    @{ Table='mem_customer_best_buy_order_item_gift'; Columns=@('uid','id'); Reason='WMS BestBuy gift join' },
    @{ Table='mem_customer_amaz_shop'; Columns=@('uid','sid'); Reason='WMS Amazon shop join' },
    @{ Table='mem_customer_walmart_shop'; Columns=@('uid','sid'); Reason='WMS Walmart shop join' },
    @{ Table='mem_customer_ship_station_shop'; Columns=@('uid','sid'); Reason='WMS ShipStation shop join' },
    @{ Table='mem_customer_best_buy_shop'; Columns=@('uid','sid'); Reason='WMS BestBuy shop join' },
    @{ Table='mem_customer_amaz_order_tracking'; Columns=@('uid','amaz_order_id'); Reason='WMS order tracking join' },
    @{ Table='sys_warehouse_outbound_m'; Columns=@('uid','amaz_order_id','type','state'); Reason='WMS outbound existence/filter query' },
    @{ Table='sys_warehouse_outbound_m'; Columns=@('uid','outbound_id'); Reason='WMS outbound detail joins' },
    @{ Table='sys_warehouse_outbound_tracking_m'; Columns=@('uid','outbound_id'); Reason='WMS outbound tracking join' },
    @{ Table='sys_warehouse_outbound_upload_file_record_m'; Columns=@('uid','outbound_id'); Reason='WMS upload-file join' },
    @{ Table='sys_warehouse_outbound_product_m'; Columns=@('uid','outbound_id','upc'); Reason='WMS outbound product join' },
    @{ Table='sys_warehouse_outbound_sn_record_m'; Columns=@('uid','outbound_id'); Reason='WMS serial-number join' },
    @{ Table='sys_warehouse_outbound_product_bo_sn_m'; Columns=@('uid','outbound_id','upc','delete'); Reason='WMS BO serial-number join' },
    @{ Table='mem_ups_capital'; Columns=@('uid','outbound_id'); Reason='WMS UPS Capital join' },
    @{ Table='mem_customer_tracking'; Columns=@('uid','outbound_id'); Reason='WMS transformed outbound_id lookup' },
    @{ Table='hot_warehouse_outbound'; Columns=@('uid','create_time'); Reason='WMS hot outbound tenant/date filter' },
    @{ Table='hot_warehouse_outbound_product'; Columns=@('uid','outbound_id','upc'); Reason='WMS hot outbound product join' },
    @{ Table='hot_warehouse_outbound_sn_record'; Columns=@('uid','outbound_id'); Reason='WMS hot serial-number join' }
)

foreach ($spec in $supplementalIndexes) {
    if (-not $targetByName.ContainsKey($spec.Table)) {
        throw "Supplemental index refers to unknown sink table '$($spec.Table)'."
    }
    Add-TargetIndex $targetByName[$spec.Table] ([string[]]$spec.Columns) $false ("query:" + $spec.Reason)
}

$allNames = [System.Collections.Generic.HashSet[string]]::new(
    [System.StringComparer]::OrdinalIgnoreCase)
$indexCount = 0
foreach ($target in $targets) {
    foreach ($index in $target.Indexes) {
        $name = Get-StableIndexName $target.Name $index.Columns $index.Unique
        if (-not $allNames.Add($name)) {
            throw "Generated duplicate PostgreSQL index name '$name'."
        }
        $index | Add-Member -NotePropertyName Name -NotePropertyValue $name
        $indexCount++
    }
}

$mysql = [System.Collections.Generic.List[string]]::new()
$mysql.Add('-- Generated from doc/db_structure.sql and config/mysql-shards-to-postgres18-wms.yaml.')
$mysql.Add('-- Run after the CDC sink has created all target tables and completed the initial snapshot.')
$mysql.Add('-- MySQL 8 / InnoDB. The helper makes reruns idempotent by generated index name.')
$mysql.Add('-- Source UNIQUE indexes on merged shard targets are intentionally regular indexes.')
$mysql.Add("-- Target tables: $($targets.Count); indexes: $indexCount.")
$mysql.Add('')
$mysql.Add('USE ' + (Quote-MySqlIdentifier $TargetSchema) + ';')
$mysql.Add('')
$mysql.Add(@'
DELIMITER $$

DROP PROCEDURE IF EXISTS `_add_wms_sink_index_if_missing`$$
CREATE PROCEDURE `_add_wms_sink_index_if_missing`(
    IN p_table_name VARCHAR(64),
    IN p_index_name VARCHAR(64),
    IN p_unique BOOLEAN,
    IN p_columns VARCHAR(2048)
)
BEGIN
    DECLARE v_message VARCHAR(255);

    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
    ) THEN
        SET v_message = CONCAT('Missing sink table: ', DATABASE(), '.', p_table_name);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = v_message;
    ELSEIF NOT EXISTS (
        SELECT 1
        FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
          AND index_name = p_index_name
    ) THEN
        SET @wms_sink_index_ddl = CONCAT(
            'ALTER TABLE `', REPLACE(DATABASE(), '`', '``'), '`.`',
            REPLACE(p_table_name, '`', '``'), '` ADD ',
            IF(p_unique, 'UNIQUE ', ''),
            'INDEX `', REPLACE(p_index_name, '`', '``'), '` (', p_columns, '), ',
            'ALGORITHM=INPLACE, LOCK=NONE'
        );
        PREPARE wms_sink_index_stmt FROM @wms_sink_index_ddl;
        EXECUTE wms_sink_index_stmt;
        DEALLOCATE PREPARE wms_sink_index_stmt;
    END IF;
END$$

DELIMITER ;
'@)

foreach ($target in $targets) {
    $mysql.Add('')
    $mysql.Add('-- ' + $target.Name + ' (source tables: ' + $target.SourceTables.Count + ')')
    if ($target.Indexes.Where({ $_.DowngradedFromUnique }).Count -gt 0) {
        $mysql.Add('-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.')
    }
    foreach ($index in $target.Indexes) {
        $columns = ($index.Columns | ForEach-Object {
            $columnName = Get-ColumnName $_
            $order = if ($_ -match '\s+(ASC|DESC)$') { ' ' + $Matches[1] } else { '' }
            (Quote-MySqlIdentifier $columnName) + $order
        }) -join ', '
        $mysql.Add((
            "CALL ``_add_wms_sink_index_if_missing``('{0}', '{1}', {2}, '{3}'); -- {4}" -f
                $target.Name,
                $index.Name,
                $(if ($index.Unique) { 'TRUE' } else { 'FALSE' }),
                $columns.Replace("'", "''"),
                $index.Origin
        ))
    }
    $mysql.Add('ANALYZE TABLE ' + (Quote-MySqlIdentifier $TargetSchema) + '.' +
        (Quote-MySqlIdentifier $target.Name) + ';')
}

$mysql.Add('')
$mysql.Add('DROP PROCEDURE IF EXISTS `_add_wms_sink_index_if_missing`;')
$mysql.Add('')

$postgres = [System.Collections.Generic.List[string]]::new()
$postgres.Add('-- Generated from doc/db_structure.sql and config/mysql-shards-to-postgres18-wms.yaml.')
$postgres.Add('-- Run after the CDC sink has created all target tables and completed the initial snapshot.')
$postgres.Add('-- PostgreSQL 18. CREATE INDEX CONCURRENTLY statements must not run inside a transaction.')
$postgres.Add('-- Source UNIQUE indexes on merged shard targets are intentionally regular indexes.')
$postgres.Add('-- IF NOT EXISTS checks the generated index name; review pre-existing differently named indexes first.')
$postgres.Add("-- Target tables: $($targets.Count); indexes: $indexCount.")

foreach ($target in $targets) {
    $postgres.Add('')
    $postgres.Add('-- ' + $target.Name + ' (source tables: ' + $target.SourceTables.Count + ')')
    if ($target.Indexes.Where({ $_.DowngradedFromUnique }).Count -gt 0) {
        $postgres.Add('-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.')
    }
    foreach ($index in $target.Indexes) {
        $columns = ($index.Columns | ForEach-Object {
            $columnName = Get-ColumnName $_
            $order = if ($_ -match '\s+(ASC|DESC)$') { ' ' + $Matches[1] } else { '' }
            (Quote-PostgresIdentifier $columnName) + $order
        }) -join ', '
        $unique = if ($index.Unique) { 'UNIQUE ' } else { '' }
        $postgres.Add((
            'CREATE {0}INDEX CONCURRENTLY IF NOT EXISTS {1} ON {2}.{3} ({4}); -- {5}' -f
                $unique,
                (Quote-PostgresIdentifier $index.Name),
                (Quote-PostgresIdentifier $TargetSchema),
                (Quote-PostgresIdentifier $target.Name),
                $columns,
                $index.Origin
        ))
    }
    $postgres.Add('ANALYZE ' + (Quote-PostgresIdentifier $TargetSchema) + '.' +
        (Quote-PostgresIdentifier $target.Name) + ';')
}
$postgres.Add('')

$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
[System.IO.File]::WriteAllLines($MySqlOutputPath, $mysql, $utf8NoBom)
[System.IO.File]::WriteAllLines($PostgresOutputPath, $postgres, $utf8NoBom)

Write-Output "Generated $indexCount indexes for $($targets.Count) sink tables."
Write-Output "MySQL:      $MySqlOutputPath"
Write-Output "PostgreSQL: $PostgresOutputPath"
