import java.util.concurrent.atomic.AtomicLong;

public class Parameters {
    public enum FillType { Random, Ordered, DropHalf, Drop90 }

    public static int      rebalanceProbPerc    = 50;
    public static int      sortedRebalanceRatio = 2;
    public static boolean  countCompactions     = false;
    public static AtomicLong compactionsNum     = new AtomicLong(0);
    public static AtomicLong engagedChunks      = new AtomicLong(0);
    public static int      range                = 2048;
    public static FillType fillType             = FillType.Random;
}
