using Apache.Arrow;
using MongoDB.Bson;
using MongoDB.Driver;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.MongoDb.Tests;

public sealed class IdRangeTests
{
    private static List<BsonValue> Sample(int count) => [.. Enumerable.Range(0, count).Select(i => (BsonValue)i)];

    [Fact]
    public void A_split_covers_everything_without_gaps_or_overlaps()
    {
        var ranges = IdRange.Split(Sample(400), 4);

        Assert.Equal(4, ranges.Count);
        Assert.Null(ranges[0].Min);
        Assert.Null(ranges[^1].Max);
        Assert.All(ranges.Zip(ranges.Skip(1)), pair => Assert.Equal(pair.First.Max, pair.Second.Min));
        Assert.Equal(new BsonValue[] { 100, 200, 300 }, ranges.Skip(1).Select(r => r.Min!));
    }

    [Fact]
    public void A_short_sample_is_not_split() => Assert.Equal([IdRange.All], IdRange.Split(Sample(399), 4));

    [Fact]
    public void Cuts_on_the_same_id_make_one_range_not_an_empty_one()
    {
        var ranges = IdRange.Split([.. Enumerable.Repeat((BsonValue)7, 400)], 4);
        Assert.Equal([new IdRange(null, 7), new IdRange(7, null)], ranges);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(33)]
    public void Partitions_outside_the_range_is_refused(int partitions)
    {
        var errors = new List<string>();
        var spec = new DatasetSpec("mongodb", "c", new Dictionary<string, object?> { ["partitions"] = partitions });
        Assert.Null(MongoDatasetConfig.Parse(spec, errors));
        Assert.Contains("'partitions' must be an integer between 1 and 32", Assert.Single(errors));
    }
}

[Collection("mongodb")]
[Trait("Category", "Docker")]
public sealed class ParallelReadFacts
{
    private readonly MongoFixture _mongo;

    public ParallelReadFacts(MongoFixture mongo)
    {
        _mongo = mongo;
        DockerFacts.SkipUnlessDocker();
    }

    private static Dictionary<string, object?> Options(int partitions, params (string, object?)[] more)
    {
        var options = new Dictionary<string, object?>
        {
            ["partitions"] = partitions,
            ["fields"] = new Dictionary<string, object?> { ["n"] = "int64" },
        };
        foreach (var (key, value) in more)
        {
            options[key] = value;
        }

        return options;
    }

    /// <summary>The rows of each partition, read at the same time as the engine does.</summary>
    private async Task<List<long>[]> ReadAsync(DatasetSpec spec)
    {
        ISourceConnector connector = new MongoConnector();
        await using var source = await connector.OpenAsync(new ConnectorConfig(_mongo.ConnectionConfig()), CancellationToken.None);
        var partitions = await source.PlanReadAsync(spec, ReadHints.None, CancellationToken.None);
        return await Task.WhenAll(partitions.Select(async partition =>
        {
            var rows = new List<long>();
            await foreach (var batch in partition.ReadAsync(BatchOptions.Default, CancellationToken.None))
            {
                rows.AddRange(((Int64Array)batch.Column(0)).Select(v => v!.Value));
                batch.Dispose();
            }

            return rows;
        }));
    }

    private static void AssertEveryRowOnce(int count, List<long>[] partitions) =>
        Assert.Equal(Enumerable.Range(0, count).Select(i => (long)i), partitions.SelectMany(p => p).Order());

    /// <summary>The case a range filter gets wrong: it would drop every id of another type.</summary>
    [Fact]
    public async Task Every_document_is_read_once_when_ids_are_of_several_types()
    {
        const int Count = 4000;
        var name = await _mongo.SeedAsync(Enumerable.Range(0, Count).Select(i => new BsonDocument
        {
            ["_id"] = (i % 5) switch
            {
                0 => i,
                1 => $"id-{i}",
                2 => ObjectId.GenerateNewId(),
                3 => new BsonDocument("k", i),
                _ => new BsonDateTime(i * 1000L),
            },
            ["n"] = (long)i,
        }));

        var partitions = await ReadAsync(new DatasetSpec("mongodb", name, Options(4)));

        Assert.Equal(4, partitions.Length);
        Assert.All(partitions, p => Assert.InRange(p.Count, Count / 10, Count / 2));
        AssertEveryRowOnce(Count, partitions);
    }

    [Fact]
    public async Task The_filter_still_applies_to_every_partition()
    {
        var name = await _mongo.SeedAsync(Enumerable.Range(0, 2000).Select(i => new BsonDocument { ["_id"] = i, ["n"] = (long)i, ["keep"] = i < 1500 }));
        var partitions = await ReadAsync(new DatasetSpec("mongodb", name, Options(3, ("filter", "{ \"keep\": true }"))));
        Assert.Equal(3, partitions.Length);
        AssertEveryRowOnce(1500, partitions);
    }

    [Fact]
    public async Task Only_a_read_without_a_watermark_is_split()
    {
        var name = await _mongo.SeedAsync(Enumerable.Range(0, 1000).Select(i => new BsonDocument { ["_id"] = i, ["n"] = (long)i }));
        var first = new DatasetSpec("mongodb", name, Options(2)) { WatermarkCursor = "n" };
        AssertEveryRowOnce(1000, await ReadAsync(first));
        Assert.Equal(2, (await ReadAsync(first)).Length);

        var next = Assert.Single(await ReadAsync(first with { WatermarkValue = "989" }));
        Assert.Equal(10, next.Count);
    }

    [Fact]
    public async Task Small_collections_and_views_are_read_with_one_cursor()
    {
        var small = await _mongo.SeedAsync(Enumerable.Range(0, 50).Select(i => new BsonDocument { ["_id"] = i, ["n"] = (long)i }));
        AssertEveryRowOnce(50, [Assert.Single(await ReadAsync(new DatasetSpec("mongodb", small, Options(4))))]);

        var large = await _mongo.SeedAsync(Enumerable.Range(0, 1000).Select(i => new BsonDocument { ["_id"] = i, ["n"] = (long)i }));
        var view = MongoFixture.NewName("view");
        await _mongo.Db.CreateViewAsync(view, large, new EmptyPipelineDefinition<BsonDocument>());
        AssertEveryRowOnce(1000, [Assert.Single(await ReadAsync(new DatasetSpec("mongodb", view, Options(4))))]);
    }
}
