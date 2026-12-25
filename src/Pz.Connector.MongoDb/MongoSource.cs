using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.MongoDb;

/// <summary>A collection as one table-shaped dataset: the schema is declared under <c>fields:</c>
/// or inferred from a sample, the engine's watermark bounds become a range on the cursor, and
/// pruning narrows the projection. One partition per dataset unless <c>partitions:</c> asks for more. No native scan: DuckDB cannot speak
/// the MongoDB wire protocol.</summary>
internal sealed class MongoSource(MongoConnectionConfig connection, MongoClient client, ILogger logger) : ISource
{
    private readonly IMongoDatabase _database = client.GetDatabase(connection.Database);
    private readonly Dictionary<string, ColumnPlan> _plans = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _planning = new(1, 1);

    public async ValueTask<DatasetSchema> GetSchemaAsync(DatasetSpec spec, CancellationToken ct)
    {
        var dataset = ParseDataset(spec);
        var plan = await PlanAsync(dataset, spec, ct).ConfigureAwait(false);
        return new DatasetSchema(plan.Schema);
    }

    public bool TryGetNativeScan(DatasetSpec spec, [NotNullWhen(true)] out NativeScan? scan)
    {
        scan = null;
        return false;
    }

    public async ValueTask<IReadOnlyList<IDatasetPartition>> PlanReadAsync(DatasetSpec spec, ReadHints hints, CancellationToken ct)
    {
        var dataset = ParseDataset(spec);
        var plan = await PlanAsync(dataset, spec, ct).ConfigureAwait(false);
        if (spec.WatermarkCursor is not null)
        {
            MongoFilterBuilder.ValidateCursor(plan, spec, connection.Redactor);
        }

        var filter = MongoFilterBuilder.Build(dataset, plan, spec, connection.Redactor);
        var projected = plan.Project(hints.Columns);
        logger.LogDebug("mongodb: dataset {Dataset}: {Columns} of {Total} columns, batch size {BatchSize}",
            spec.Dataset, projected.Columns.Count, plan.Columns.Count, dataset.BatchSize);
        var collection = _database.GetCollection<BsonDocument>(dataset.Collection);
        var ranges = await RangesAsync(collection, dataset, plan, spec, ct).ConfigureAwait(false);
        return [.. ranges.Select(range => new MongoPartition(connection, collection, dataset, projected, filter, range, spec, logger))];
    }

    /// <summary>The <c>_id</c> ranges to read side by side. One range, the whole collection, unless
    /// the user asked for more and splitting makes sense: a read bounded by a watermark is small and
    /// wants the cursor field's index, which a range of <c>_id</c> would take away from it, and a view
    /// or a time-series collection has no <c>_id</c> index to range over.</summary>
    private async Task<IReadOnlyList<IdRange>> RangesAsync(
        IMongoCollection<BsonDocument> collection, MongoDatasetConfig dataset, ColumnPlan plan, DatasetSpec spec, CancellationToken ct)
    {
        if (dataset.Partitions == 1 || MongoFilterBuilder.CursorBounds(plan, spec, connection.Redactor) is not null)
        {
            return [IdRange.All];
        }

        var stats = ConnectorStats.Current;
        try
        {
            var options = new ListCollectionsOptions { Filter = new BsonDocument("name", dataset.Collection) };
            stats.AddRequests(1);
            using var found = await _database.ListCollectionsAsync(options, ct).ConfigureAwait(false);
            var info = await found.FirstOrDefaultAsync(ct).ConfigureAwait(false);
            if (info is null || info.GetValue("type", "collection") != "collection")
            {
                return [IdRange.All];
            }

            var size = dataset.Partitions * IdRange.SamplesPerRange;
            BsonDocument[] stages = [new("$sample", new BsonDocument("size", size)), new("$project", new BsonDocument("_id", 1)), new("$sort", new BsonDocument("_id", 1))];
            stats.AddRequests(1);
            using var sampled = await collection.AggregateAsync<BsonDocument>(stages, cancellationToken: ct).ConfigureAwait(false);
            var ids = (await sampled.ToListAsync(ct).ConfigureAwait(false)).ConvertAll(d => d["_id"]);
            var ranges = IdRange.Split(ids, dataset.Partitions);
            logger.LogDebug("mongodb: dataset {Dataset}: reading {Ranges} ranges of _id side by side", spec.Dataset, ranges.Count);
            return ranges;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw MongoErrors.Wrap(ex, connection.Redactor, $"dataset '{spec.Dataset}': splitting '{dataset.Collection}'");
        }
    }

    public ValueTask DisposeAsync()
    {
        client.Dispose();
        _planning.Dispose();
        return ValueTask.CompletedTask;
    }

    /// <summary>A declared schema is the plan. Otherwise the first <c>sample_size</c> documents
    /// matching the user's filter (not the watermark bounds, so an incremental read plans the same
    /// columns as a full one), in ascending <c>_id</c>, are inferred from; an empty sample is a
    /// refusal, because a dataset with no columns is a misconfiguration, not an empty table. The
    /// engine asks for the schema and then plans the read; one sample serves both calls, so the
    /// staging table and the batches that land in it cannot disagree on the columns because a
    /// document arrived in between.</summary>
    private async Task<ColumnPlan> PlanAsync(MongoDatasetConfig dataset, DatasetSpec spec, CancellationToken ct)
    {
        if (dataset.Fields is { } fields)
        {
            return new ColumnPlan(fields);
        }

        var key = $"{spec.Dataset}\n{dataset.Collection}\n{dataset.SampleSize}\n{dataset.Filter}";
        await _planning.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_plans.TryGetValue(key, out var plan))
            {
                plan = await InferAsync(dataset, spec, ct).ConfigureAwait(false);
                _plans[key] = plan;
            }

            return plan;
        }
        finally
        {
            _planning.Release();
        }
    }

    private async Task<ColumnPlan> InferAsync(MongoDatasetConfig dataset, DatasetSpec spec, CancellationToken ct)
    {
        var redactor = connection.Redactor;
        var context = $"dataset '{spec.Dataset}'";
        var collection = _database.GetCollection<BsonDocument>(dataset.Collection);
        var inference = new SchemaInference(spec.Dataset, redactor);
        var stats = ConnectorStats.Current;
        try
        {
            var options = new FindOptions<BsonDocument>
            {
                Sort = new BsonDocument("_id", 1),
                Limit = dataset.SampleSize,
                BatchSize = Math.Min(dataset.BatchSize, dataset.SampleSize),
            };
            using var cursor = await collection.FindAsync(dataset.Filter ?? [], options, ct).ConfigureAwait(false);
            stats.AddRequests(1);
            var pages = 0;
            while (await cursor.MoveNextAsync(ct).ConfigureAwait(false))
            {
                if (pages++ > 0)
                {
                    stats.AddRequests(1);
                }

                foreach (var document in cursor.Current)
                {
                    inference.Observe(document);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw MongoErrors.Wrap(ex, redactor, $"{context}: sampling '{dataset.Collection}'");
        }

        if (inference.Documents == 0)
        {
            var exists = await CollectionExistsAsync(dataset.Collection, context, ct).ConfigureAwait(false);
            throw MongoErrors.Fatal(exists
                ? $"{context}: '{dataset.Collection}' has no document matching the filter to infer a schema from; declare the columns under fields:"
                : $"{context}: collection '{dataset.Collection}' does not exist in database '{connection.Database}'; create it or fix 'collection:'", redactor);
        }

        var plan = inference.Plan();
        logger.LogDebug("mongodb: dataset {Dataset}: inferred {Columns} columns from {Documents} documents", spec.Dataset, plan.Columns.Count, inference.Documents);
        return plan;
    }

    private async Task<bool> CollectionExistsAsync(string name, string context, CancellationToken ct)
    {
        try
        {
            var options = new ListCollectionNamesOptions { Filter = new BsonDocument("name", name) };
            ConnectorStats.Current.AddRequests(1);
            using var names = await _database.ListCollectionNamesAsync(options, ct).ConfigureAwait(false);
            return await names.AnyAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw MongoErrors.Wrap(ex, connection.Redactor, $"{context}: listing collections");
        }
    }

    private MongoDatasetConfig ParseDataset(DatasetSpec spec)
    {
        var errors = new List<string>();
        return MongoDatasetConfig.Parse(spec, errors) ?? throw MongoErrors.Fatal(string.Join("; ", errors), connection.Redactor);
    }
}
