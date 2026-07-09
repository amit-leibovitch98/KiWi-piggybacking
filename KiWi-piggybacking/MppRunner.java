import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

public class MppRunner {

    static final int   WARMUP_MS     = 3_000;
    static final int   DURATION_MS   = 5_000;
    static final int   RUNS          = 3;
    static final int   MAX_THREADS   = 40;

    static final int[] THREAD_COUNTS = {1, 16, 32, 40}; 

    static final Object[][] SCENARIOS = {
        {"Baseline tiny   (size=2K,   10% puts)",    2_000,    4_096,  10},
        {"Put-only medium (size=50K, 100% puts)",   50_000,  100_000, 100},
        {"Put-only large  (size=200K,100% puts)",  200_000,  400_000, 100},
        {"Mixed workload  (size=200K, 50% puts)",  200_000,  400_000,  50},
    };

    public static void main(String[] args) throws Exception {

        boolean quick = args.length > 0 && args[0].equals("--quick");
        int warmup   = quick ?   500 : WARMUP_MS;
        int duration = quick ? 1_000 : DURATION_MS;
        int runs     = quick ?     1 : RUNS;
        int[] threads = quick ? new int[]{1, 4, 8} : THREAD_COUNTS;

        KiWi.MAX_THREADS = MAX_THREADS;

        System.out.println("=== KiWi  –  Piggybacking-on-Rebalance A/B Benchmark ===");
        System.out.printf(  "    Warmup %dms  |  Duration %dms  |  %d runs per cell%s%n%n",
                            warmup, duration, runs, quick ? "  [QUICK MODE]" : "");

        long[][][] results    = new long[2][SCENARIOS.length][threads.length];
        long[][][] restarts   = new long[2][SCENARIOS.length][threads.length];
        long[][][] piggybacks = new long[2][SCENARIOS.length][threads.length];

        for (int m = 0; m < 2; m++) {
            boolean piggyback = (m == 1);
            KiWi.PIGGYBACK_ON_REBALANCE = piggyback;

            System.out.printf("──── Piggybacking %-3s ────%n", piggyback ? "ON" : "OFF");

            for (int s = 0; s < SCENARIOS.length; s++) {
                String label    = (String)  SCENARIOS[s][0];
                int    initSize = (Integer) SCENARIOS[s][1];
                int    keyRange = (Integer) SCENARIOS[s][2];
                int    writePct = (Integer) SCENARIOS[s][3];

                System.out.println("  " + label);

                for (int ti = 0; ti < threads.length; ti++) {
                    int t = threads[ti];
                    long sum = 0;
                    long restartSum = 0;
                    long piggybackSum = 0;
                    
                    for (int r = 0; r < runs; r++) {
                        KiWi.restartCounter.reset();
                        KiWi.successfulPiggybacks.reset();

                        KiWi<Integer,Integer> kiwi = buildKiWi(initSize, keyRange);
                        sum += timedRun(kiwi, t, keyRange, writePct, warmup, duration);

                        restartSum   += KiWi.restartCounter.sum();
                        piggybackSum += KiWi.successfulPiggybacks.sum();
                    }
                    long avg = sum / runs;
                    long avgRestarts   = restartSum   / runs;
                    long avgPiggybacks = piggybackSum / runs;
                    
                    results[m][s][ti]    = avg;
                    restarts[m][s][ti]   = avgRestarts;
                    piggybacks[m][s][ti] = avgPiggybacks;
                    
                    System.out.printf("    %2d threads: %,12d ops/s  (restarts: %,d  piggybacks: %,d)%n",
                                      t, avg, avgRestarts, avgPiggybacks);
                }
                System.out.println();
            }
        }

        System.out.println();
        System.out.println("══════════════════════════════════════════════════════════════════════════════════════════════════════════");
        System.out.println(" COMPARISON                       |       THROUGHPUT (ops/s)      |    RESTARTS (OFF/ON)  | PIGGYBACKS (ON) ");
        System.out.println(" Scenarios & Threads              |    OFF          ON     Speedup|    OFF         ON     |      ON         ");
        System.out.println("══════════════════════════════════════════════════════════════════════════════════════════════════════════");

        for (int s = 0; s < SCENARIOS.length; s++) {
            System.out.println("  " + SCENARIOS[s][0]);
            for (int ti = 0; ti < threads.length; ti++) {
                long off = results[0][s][ti];
                long on  = results[1][s][ti];
                long offRestarts   = restarts[0][s][ti];
                long onRestarts    = restarts[1][s][ti];
                long onPiggybacks  = piggybacks[1][s][ti];
                
                double pct = off == 0 ? 0 : 100.0 * (on - off) / off;
                
                System.out.printf("    %2d threads:                   |%,12d %,13d  %+6.1f%% |%,11d %,10d |%,14d%n",
                                  threads[ti], off, on, pct, offRestarts, onRestarts, onPiggybacks);
            }
            System.out.println("──────────────────────────────────────────────────────────────────────────────────────────────────────────");
        }
        System.out.println("══════════════════════════════════════════════════════════════════════════════════════════════════════════");
    }

    static KiWi<Integer,Integer> buildKiWi(int initSize, int keyRange) {
        KiWi<Integer,Integer> kiwi = new KiWi<>(new ChunkInt(), true);
        Random rng = new Random(42);
        for (int i = 0; i < initSize; i++)
            kiwi.put(rng.nextInt(keyRange), rng.nextInt(Integer.MAX_VALUE));
        return kiwi;
    }

    static long timedRun(KiWi<Integer,Integer> kiwi, int numThreads,
                         int keyRange, int writePct,
                         int warmupMs, int durationMs) throws InterruptedException {
        AtomicBoolean measuring = new AtomicBoolean(false);
        AtomicBoolean stop      = new AtomicBoolean(false);

        Worker[] workers = new Worker[numThreads];
        for (int i = 0; i < numThreads; i++)
            workers[i] = new Worker(kiwi, keyRange, writePct, measuring, stop);

        for (Worker w : workers) w.start();
        Thread.sleep(warmupMs);
        measuring.set(true);
        Thread.sleep(durationMs);
        stop.set(true);
        for (Worker w : workers) w.join();

        long total = 0;
        for (Worker w : workers) total += w.count;
        return total * 1000L / durationMs;
    }

    static class Worker extends Thread {
        final KiWi<Integer,Integer> kiwi;
        final int keyRange, writePct;
        final AtomicBoolean measuring, stop;
        volatile long count = 0;

        Worker(KiWi<Integer,Integer> kiwi, int keyRange, int writePct,
               AtomicBoolean measuring, AtomicBoolean stop) {
            this.kiwi = kiwi;  this.keyRange = keyRange;
            this.writePct = writePct;  this.measuring = measuring;  this.stop = stop;
            setDaemon(true);
        }

        @Override public void run() {
            Random rng  = new Random(getId());
            long   ops  = 0;
            while (!stop.get()) {
                int key = rng.nextInt(keyRange);
                if (rng.nextInt(100) < writePct) kiwi.put(key, key);
                else                              kiwi.get(key);
                if (measuring.get()) ops++;
            }
            count = ops;
        }
    }
}
