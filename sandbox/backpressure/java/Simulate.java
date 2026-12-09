import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;

/**
 * Backpressure sandbox: producer -> queue -> consumer.
 * Same CLI as python/simulate.py. --metrics off|on for lean histogram flavour.
 */
public final class Simulate {

  private static final double[] LE_BUCKETS = {
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0
  };

  private Simulate() {}

  static final class Stats {
    int produced;
    int consumed;
    int blocked;
    int rejected;
    int maxDepth;
  }

  static final class Histogram {
    final int[] counts = new int[LE_BUCKETS.length];
    int infCount;
    double obsSum;
    int obsCount;

    void observe(double seconds) {
      obsSum += seconds;
      obsCount++;
      infCount++;
      for (int i = 0; i < LE_BUCKETS.length; i++) {
        if (seconds <= LE_BUCKETS[i]) {
          counts[i]++;
        }
      }
    }

    int seriesEstimate() {
      return LE_BUCKETS.length + 1 + 2;
    }
  }

  static double fakeLatencySeconds(int msgId, double consumerRate) {
    double base = 1.0 / Math.max(consumerRate, 0.1);
    double wobble = 0.5 + (msgId % 10) / 10.0;
    return base * wobble;
  }

  static void simulate(
      double producerRate,
      double consumerRate,
      int capacity,
      double seconds,
      String policy,
      Double spikeUntil,
      String metrics,
      double dt) {

    if (!policy.equals("block") && !policy.equals("reject") && !policy.equals("unbounded")) {
      throw new IllegalArgumentException("policy must be block, reject, or unbounded");
    }
    if (!metrics.equals("off") && !metrics.equals("on")) {
      throw new IllegalArgumentException("metrics must be off or on");
    }

    long effectiveCapacity = capacity;
    if (policy.equals("unbounded")) {
      effectiveCapacity = Long.MAX_VALUE / 4;
    } else if (capacity <= 0) {
      throw new IllegalArgumentException("capacity must be > 0 unless policy=unbounded");
    }

    Deque<Integer> q = new ArrayDeque<>();
    Stats stats = new Stats();
    Histogram hist = metrics.equals("on") ? new Histogram() : null;
    double t = 0.0;
    int msgId = 0;
    double prodCredit = 0.0;
    double consCredit = 0.0;
    long wall0 = System.nanoTime();

    String capLabel = policy.equals("unbounded") ? "unbounded" : Integer.toString(capacity);
    System.out.printf(
        "P=%.1f/s  C=%.1f/s  capacity=%s  policy=%s  metrics=%s%n",
        producerRate, consumerRate, capLabel, policy, metrics);
    if (hist != null) {
      System.out.printf(
          "metrics pack: lean histogram  le=%s+Inf  series≈%d (fixed; does not grow with QPS)%n",
          Arrays.toString(LE_BUCKETS), hist.seriesEstimate());
    }
    if (spikeUntil != null) {
      System.out.printf("spike: producer runs at P until t=%.1fs, then P/4%n", spikeUntil);
    }
    System.out.println();
    System.out.printf(
        "%6s  %8s  %8s  %8s  %8s  %8s%n",
        "t", "depth", "produced", "consumed", "blocked", "rejected");

    while (t <= seconds + 1e-9) {
      double p = producerRate;
      if (spikeUntil != null && t >= spikeUntil) {
        p = producerRate / 4.0;
      }

      prodCredit += p * dt;
      consCredit += consumerRate * dt;

      while (prodCredit >= 1.0) {
        if (q.size() >= effectiveCapacity) {
          if (policy.equals("block")) {
            stats.blocked++;
            break;
          }
          if (policy.equals("reject")) {
            stats.rejected++;
            prodCredit -= 1.0;
            continue;
          }
        }
        msgId++;
        q.addLast(msgId);
        stats.produced++;
        prodCredit -= 1.0;
      }

      while (consCredit >= 1.0 && !q.isEmpty()) {
        int mid = q.removeFirst();
        stats.consumed++;
        consCredit -= 1.0;
        if (hist != null) {
          hist.observe(fakeLatencySeconds(mid, consumerRate));
        }
      }
      if (q.isEmpty()) {
        consCredit = Math.min(consCredit, 1.0);
      }

      int depth = q.size();
      stats.maxDepth = Math.max(stats.maxDepth, depth);

      if (Math.abs(t * 10 - Math.round(t * 10)) < 1e-6 || t == 0) {
        if ((int) (t * 10) % 5 == 0) {
          System.out.printf(
              "%6.1f  %8d  %8d  %8d  %8d  %8d%n",
              t, depth, stats.produced, stats.consumed, stats.blocked, stats.rejected);
        }
      }

      t += dt;
    }

    double wall = (System.nanoTime() - wall0) / 1e9;

    System.out.println();
    System.out.println("--- summary ---");
    System.out.printf(
        "produced=%d  consumed=%d  final_depth=%d%n",
        stats.produced, stats.consumed, q.size());
    System.out.printf(
        "max_depth=%d  blocked=%d  rejected=%d%n",
        stats.maxDepth, stats.blocked, stats.rejected);
    System.out.printf("wall_seconds=%.4f  metrics=%s%n", wall, metrics);
    double steadyDebt = producerRate - consumerRate;
    if (spikeUntil == null && steadyDebt > 0 && policy.equals("unbounded")) {
      System.out.printf(
          "expected depth growth ≈ %.1f msg/s  → ~%.0f over %.0fs%n",
          steadyDebt, steadyDebt * seconds, seconds);
    }
    if (policy.equals("block") && stats.blocked > 0) {
      System.out.println("backpressure engaged: producer blocked when queue was full");
    }
    if (policy.equals("reject") && stats.rejected > 0) {
      System.out.println("shedding engaged: producer offers rejected when queue was full");
    }

    if (hist != null && hist.obsCount > 0) {
      System.out.println();
      System.out.println("--- metrics (lean histogram) ---");
      System.out.printf("observes=%d  sum_seconds=%.4f%n", hist.obsCount, hist.obsSum);
      double target = 0.95 * hist.obsCount;
      double p95 = Double.POSITIVE_INFINITY;
      for (int i = 0; i < LE_BUCKETS.length; i++) {
        if (hist.counts[i] >= target) {
          p95 = LE_BUCKETS[i];
          break;
        }
      }
      System.out.printf("approx_p95_seconds≤%s  (from le ceilings; coarse)%n", Double.toString(p95));
      System.out.printf(
          "series_estimate=%d  (buckets+Inf+_sum+_count; flat with QPS)%n", hist.seriesEstimate());
      System.out.println("le bucket counts (cumulative: count = observes with latency ≤ le):");
      for (int i = 0; i < LE_BUCKETS.length; i++) {
        System.out.printf("  le=%s  count=%d%n", Double.toString(LE_BUCKETS[i]), hist.counts[i]);
      }
      System.out.printf("  le=+Inf  count=%d%n", hist.infCount);
    }
  }

  public static void main(String[] args) {
    double producerRate = 12.0;
    double consumerRate = 4.0;
    int capacity = 20;
    double seconds = 15.0;
    String policy = "block";
    Double spikeUntil = null;
    String metrics = "off";

    for (int i = 0; i < args.length; i++) {
      String flag = args[i];
      if (flag.equals("--producer-rate")) {
        producerRate = Double.parseDouble(args[++i]);
      } else if (flag.equals("--consumer-rate")) {
        consumerRate = Double.parseDouble(args[++i]);
      } else if (flag.equals("--capacity")) {
        capacity = Integer.parseInt(args[++i]);
      } else if (flag.equals("--seconds")) {
        seconds = Double.parseDouble(args[++i]);
      } else if (flag.equals("--policy")) {
        policy = args[++i];
      } else if (flag.equals("--spike-until")) {
        spikeUntil = Double.parseDouble(args[++i]);
      } else if (flag.equals("--metrics")) {
        metrics = args[++i];
      } else {
        throw new IllegalArgumentException("unknown arg: " + flag);
      }
    }

    simulate(producerRate, consumerRate, capacity, seconds, policy, spikeUntil, metrics, 0.1);
  }
}
