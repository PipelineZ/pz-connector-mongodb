using MongoDB.Bson;
using MongoDB.Driver;

namespace Pz.Connector.MongoDb;

/// <summary>A range of <c>_id</c>: from <paramref name="Min"/>, included, up to <paramref name="Max"/>,
/// not included; null is open. Every document falls in exactly one range of a split, whatever is written
/// meanwhile, because an <c>_id</c> never changes.
///
/// The range is the find's <c>min</c>/<c>max</c> index bounds and not a <c>$gte</c>/<c>$lt</c> filter: a
/// filter compares only values of the bound's own BSON type, so in a collection that mixes, say, strings
/// and ObjectIds it would silently drop the documents of the other type. Index bounds follow the index's
/// order, which covers every type.</summary>
internal sealed record IdRange(BsonValue? Min, BsonValue? Max)
{
    /// <summary>Enough that a range holds roughly its share of the collection.</summary>
    public const int SamplesPerRange = 100;

    public static readonly IdRange All = new(null, null);

    /// <summary>Cuts at evenly spaced ids of a sorted sample. A sample that came back short means the
    /// collection has only that many documents, which is not worth splitting.</summary>
    public static IReadOnlyList<IdRange> Split(IReadOnlyList<BsonValue> sortedSample, int count)
    {
        if (sortedSample.Count < count * SamplesPerRange)
        {
            return [All];
        }

        // $sample may return a document twice, so two cuts can fall on one id.
        var cuts = Enumerable.Range(1, count - 1).Select(i => sortedSample[i * sortedSample.Count / count]).Distinct().ToList();
        var ranges = new List<IdRange>(cuts.Count + 1);
        BsonValue? from = null;
        foreach (var cut in cuts)
        {
            ranges.Add(new IdRange(from, cut));
            from = cut;
        }

        ranges.Add(new IdRange(from, null));
        return ranges;
    }

    public void ApplyTo(FindOptions<BsonDocument> options)
    {
        if (Min is null && Max is null)
        {
            return;
        }

        options.Hint = new BsonDocument("_id", 1); // the server requires a hint with min and max
        options.Min = Min is null ? null : new BsonDocument("_id", Min);
        options.Max = Max is null ? null : new BsonDocument("_id", Max);
    }
}
