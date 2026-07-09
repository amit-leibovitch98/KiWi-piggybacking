import java.util.List;

public interface Compactor<K extends Comparable<K>,V> {
    List<Chunk<K, V>> compact(List<Chunk<K, V>> frozenChunks, ScanIndex<K> scanIndex);
}
