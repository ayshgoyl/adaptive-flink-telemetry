import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.api.java.tuple.Tuple6;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

import org.knowm.xchart.BitmapEncoder;
import org.knowm.xchart.CategoryChart;
import org.knowm.xchart.CategoryChartBuilder;
import org.knowm.xchart.XYChart;
import org.knowm.xchart.XYChartBuilder;
import org.knowm.xchart.style.Styler;
import org.knowm.xchart.BitmapEncoder.BitmapFormat;

import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

/**
 * Java equivalent of the supplied PyFlink script:
 *
 * Out-of-Order IoT Telemetry: PyFlink Native Watermarks & Checkpoint Recovery
 *
 * Updated version:
 *
 * 1. Static watermarks are event-driven.
 * 2. Adaptive watermarks are event-driven.
 * 3. Watermarks are guaranteed to be monotonically increasing.
 * 4. Configuration printing correctly displays STATIC values.
 * 5. The benchmark remains structurally equivalent to the original design.
 *
 * NumPy/Pandas/Matplotlib operations are implemented using Java
 * arrays/collections, CSV writers, and XChart.
 */
public class IoTTelemetryBenchmark {

    // ----------------------------------------------------------------------
    // Global configuration
    // ----------------------------------------------------------------------

    static final Config CFG = new Config();

    /**
     * Kept for CLI compatibility.
     *
     * NOTE:
     * The benchmark's custom watermark generators now emit watermarks
     * directly from onEvent(), so this processing-time interval is no
     * longer required for the benchmark logic.
     */
    static Integer WM_INTERVAL_MS = null;

    static List<String> STRATS = new ArrayList<>();

    static final double[] STATIC_L = { 2.0, 5.0, 10.0 };

    static final String[] SCENARIO_NAMES = {
            "E1 ordered",
            "E2 moderate",
            "E3 high"
    };

    static final double[] SCENARIO_P = {
            0.0,
            0.075,
            0.25
    };

    // ----------------------------------------------------------------------
    // Configuration
    // ----------------------------------------------------------------------

    static class Config {

        int S = 200;
        int T = 2500;
        int WIN = 60;

        double TOL = 0.01;

        // Adaptive watermark parameters
        double ALPHA = 0.002;
        double K = 4.0;
        double LMIN = 1.0;
        double LMAX = 15.0;

        int RUNS = 3;

        int[][] BURSTS = {
                { 500, 700 },
                { 1300, 1500 }
        };

        void quick() {
            S = 20;
            T = 600;
            RUNS = 1;

            BURSTS = new int[][] {
                    { 150, 250 },
                    { 400, 500 }
            };
        }

        Map<String, Object> asMap() {

            Map<String, Object> m = new LinkedHashMap<>();

            m.put("S", S);
            m.put("T", T);
            m.put("WIN", WIN);
            m.put("TOL", TOL);
            m.put("ALPHA", ALPHA);
            m.put("K", K);
            m.put("LMIN", LMIN);
            m.put("LMAX", LMAX);

            // FIX:
            // Arrays.toString(...) instead of double[].toString()
            m.put("STATIC", Arrays.toString(STATIC_L));

            m.put("RUNS", RUNS);

            List<List<Integer>> bursts = new ArrayList<>();

            for (int[] b : BURSTS) {
                bursts.add(Arrays.asList(b[0], b[1]));
            }

            m.put("BURSTS", bursts);

            return m;
        }
    }

    static void buildStrats() {

        STRATS.clear();

        for (double l : STATIC_L) {
            STRATS.add(formatSeconds(l));
        }

        STRATS.add("Adaptive");
    }

    static String formatSeconds(double seconds) {

        if (seconds == Math.rint(seconds)) {
            return "Static " + (int) seconds + "s";
        }

        return String.format(
                Locale.US,
                "Static %.1fs",
                seconds);
    }

    // ----------------------------------------------------------------------
    // Data model
    // ----------------------------------------------------------------------

    static final class TelemetryRecord {

        int sensorId;
        double eventTimestamp;
        double temperature;
        double humidity;
        double delay;
        double arrivalTimestamp;

        TelemetryRecord(
                int sensorId,
                double eventTimestamp,
                double temperature,
                double humidity,
                double delay,
                double arrivalTimestamp) {

            this.sensorId = sensorId;
            this.eventTimestamp = eventTimestamp;
            this.temperature = temperature;
            this.humidity = humidity;
            this.delay = delay;
            this.arrivalTimestamp = arrivalTimestamp;
        }
    }

    static final class MetricRow {

        String scenario;
        String strategy;
        int run;

        double latency;
        int lateDrops;
        double accuracy;

        Map<String, Object> asMap() {

            Map<String, Object> m = new LinkedHashMap<>();

            m.put("scenario", scenario);
            m.put("strategy", strategy);
            m.put("run", run);
            m.put("latency", latency);
            m.put("late_drops", lateDrops);
            m.put("accuracy", accuracy);

            return m;
        }
    }

    static final class SummaryRow {

        String scenario;
        String strategy;

        double lateDrops;
        double accuracy;
        double latency;

        Map<String, Object> asMap() {

            Map<String, Object> m = new LinkedHashMap<>();

            m.put("scenario", scenario);
            m.put("strategy", strategy);
            m.put("late_drops", lateDrops);
            m.put("accuracy", accuracy);
            m.put("latency", latency);

            return m;
        }
    }

    static final class EvaluationMetrics {

        int lateDrops;
        double accuracy;

        EvaluationMetrics(
                int lateDrops,
                double accuracy) {

            this.lateDrops = lateDrops;
            this.accuracy = accuracy;
        }
    }

    static final class OutputAndTime {

        List<Tuple5<Integer, Double, Double, Double, Integer>> records;
        double seconds;

        OutputAndTime(
                List<Tuple5<Integer, Double, Double, Double, Integer>> records,
                double seconds) {

            this.records = records;
            this.seconds = seconds;
        }
    }

    static final class CheckpointResult {

        List<CheckpointTableRow> table;
        List<IntervalOverheadRow> byInterval;

        CheckpointResult(
                List<CheckpointTableRow> table,
                List<IntervalOverheadRow> byInterval) {

            this.table = table;
            this.byInterval = byInterval;
        }
    }

    static final class CheckpointTableRow {

        String config;
        double execS;
        double overheadPct;

        CheckpointTableRow(
                String config,
                double execS,
                double overheadPct) {

            this.config = config;
            this.execS = execS;
            this.overheadPct = overheadPct;
        }

        Map<String, Object> asMap() {

            Map<String, Object> m = new LinkedHashMap<>();

            m.put("Config", config);
            m.put("Exec_s", round(execS, 2));
            m.put("Overhead_pct", round(overheadPct, 1));

            return m;
        }
    }

    static final class IntervalOverheadRow {

        int intervalS;
        double overheadPct;

        IntervalOverheadRow(
                int intervalS,
                double overheadPct) {

            this.intervalS = intervalS;
            this.overheadPct = overheadPct;
        }

        Map<String, Object> asMap() {

            Map<String, Object> m = new LinkedHashMap<>();

            m.put("interval_s", intervalS);
            m.put("overhead_pct", overheadPct);

            return m;
        }
    }

    static final class TrajectoryRow {

        double timeMin;
        double adaptiveLS;

        TrajectoryRow(
                double timeMin,
                double adaptiveLS) {

            this.timeMin = timeMin;
            this.adaptiveLS = adaptiveLS;
        }

        Map<String, Object> asMap() {

            Map<String, Object> m = new LinkedHashMap<>();

            m.put("time_min", timeMin);
            m.put("adaptive_L_s", adaptiveLS);

            return m;
        }
    }

    // ----------------------------------------------------------------------
    // 1. IoT telemetry data generator
    // ----------------------------------------------------------------------

    /**
     * Equivalent of NumPy's default_rng(seed) for the operations
     * required by this benchmark.
     *
     * Java's Random does NOT produce the same numerical sequence as
     * NumPy PCG64, but the same distributions and seed flow are preserved.
     */
    static final class SimpleRng {

        private final Random random;

        SimpleRng(long seed) {
            this.random = new Random(seed);
        }

        double nextDouble() {
            return random.nextDouble();
        }

        double nextGaussian() {
            return random.nextGaussian();
        }

        double uniform(
                double lo,
                double hi) {

            return lo + (hi - lo) * nextDouble();
        }

        double logNormal(
                double mu,
                double sigma) {

            return Math.exp(
                    mu + sigma * nextGaussian());
        }
    }

    static TelemetryRecord[] generate(
            double pDelay,
            long seed) {

        return generate(
                pDelay,
                seed,
                CFG);
    }

    static TelemetryRecord[] generate(
            double pDelay,
            long seed,
            Config c) {

        SimpleRng rng = new SimpleRng(seed);

        int S = c.S;
        int T = c.T;

        int n = S * T;

        // One random phase offset per sensor
        double[] phase = new double[S];

        for (int s = 0; s < S; s++) {
            phase[s] = rng.nextDouble();
        }

        TelemetryRecord[] rows = new TelemetryRecord[n];

        int k = 0;

        for (int s = 0; s < S; s++) {

            for (int t = 0; t < T; t++) {

                double ts = t + phase[s];

                // ----------------------------------------------------------
                // Temperature
                // ----------------------------------------------------------

                double temp = 22.0
                        + 3.0
                                * Math.sin(
                                        2.0
                                                * Math.PI
                                                * ts
                                                / 600.0)
                        + rng.nextGaussian();

                // ----------------------------------------------------------
                // Humidity
                // ----------------------------------------------------------

                double hum = 55.0
                        + 8.0
                                * Math.cos(
                                        2.0
                                                * Math.PI
                                                * ts
                                                / 900.0)
                        + 3.0
                                * rng.nextGaussian();

                // ----------------------------------------------------------
                // Baseline network delay
                // ----------------------------------------------------------

                double base = rng.logNormal(
                        Math.log(0.15),
                        0.4);

                // ----------------------------------------------------------
                // Burst-aware delay probability
                // ----------------------------------------------------------

                double p = pDelay;

                if (pDelay > 0.0) {

                    for (int[] burst : c.BURSTS) {

                        if (ts >= burst[0]
                                && ts < burst[1]) {

                            p = Math.min(
                                    2.0 * pDelay,
                                    0.6);

                            break;
                        }
                    }
                }

                // ----------------------------------------------------------
                // Delayed or normal event
                // ----------------------------------------------------------

                boolean delayed = rng.nextDouble() < p;

                // Delay category:
                //
                // 70%: 0.5 - 3 s
                // 25%: 3 - 8 s
                // 5%: 8 - 20 s
                //
                double catP = rng.nextDouble();

                int cat;

                if (catP < 0.70) {
                    cat = 0;
                } else if (catP < 0.95) {
                    cat = 1;
                } else {
                    cat = 2;
                }

                double[] lows = {
                        0.5,
                        3.0,
                        8.0
                };

                double[] highs = {
                        3.0,
                        8.0,
                        20.0
                };

                double lo = lows[cat];
                double hi = highs[cat];

                double d = delayed
                        ? rng.uniform(lo, hi)
                        : base;

                // Simulated arrival time
                double arr = ts + d;

                rows[k++] = new TelemetryRecord(
                        s,
                        ts,
                        temp,
                        hum,
                        d,
                        arr);
            }
        }

        // --------------------------------------------------------------
        // Critical:
        //
        // Sort by simulated arrival timestamp.
        //
        // This is what creates the out-of-order stream seen by Flink.
        // --------------------------------------------------------------

        Arrays.sort(
                rows,
                Comparator.comparingDouble(
                        r -> r.arrivalTimestamp));

        return rows;
    }

    // ----------------------------------------------------------------------
    // 2. Native Flink components
    // ----------------------------------------------------------------------

    /**
     * Converts the simulated event timestamp from seconds to milliseconds.
     */
    static final class TelemetryTimestampAssigner
            implements SerializableTimestampAssigner<Tuple6<Integer, Double, Double, Double, Double, Double>> {

        @Override
        public long extractTimestamp(
                Tuple6<Integer, Double, Double, Double, Double, Double> value,
                long recordTimestamp) {

            // event_timestamp is stored in seconds.
            // Flink event time uses milliseconds.
            return (long) (value.f1 * 1000.0);
        }
    }

    // ----------------------------------------------------------------------
    // Monotonic watermark helper
    // ----------------------------------------------------------------------

    /**
     * Emits a watermark only when it is greater than the last emitted
     * watermark.
     *
     * Why this exists:
     *
     * For the adaptive strategy, currentL can increase suddenly.
     *
     * Example:
     *
     * maxTs = 100 s
     * L = 2 s
     * WM = 98 s
     *
     * Next event:
     * maxTs = 101 s
     * L = 10 s
     * WM = 91 s
     *
     * A watermark MUST NOT move backwards.
     */
    static abstract class MonotonicWatermarkGenerator<T>
            implements WatermarkGenerator<T> {

        long lastEmittedWatermark = Long.MIN_VALUE;

        protected void emitMonotonic(
                WatermarkOutput output,
                long candidateWatermark) {

            if (candidateWatermark > lastEmittedWatermark) {

                output.emitWatermark(
                        new Watermark(
                                candidateWatermark));

                lastEmittedWatermark = candidateWatermark;
            }
        }
    }

    // ----------------------------------------------------------------------
    // Static watermark generator
    // ----------------------------------------------------------------------

    /**
     * Event-driven static watermark generator.
     *
     * For a fixed lateness L:
     *
     * watermark =
     *
     * maximum event timestamp observed
     * -
     * L
     *
     * The watermark is emitted after every event.
     *
     * This avoids the benchmark depending on how quickly the JVM processes
     * the bounded fromData() collection.
     */
    static final class StaticWatermarkGenerator
            extends MonotonicWatermarkGenerator<Tuple6<Integer, Double, Double, Double, Double, Double>> {

        private final long outOfOrdernessMs;

        private long maxTs = Long.MIN_VALUE;

        StaticWatermarkGenerator(
                double latenessSeconds) {

            this.outOfOrdernessMs = (long) (latenessSeconds * 1000.0);
        }

        @Override
        public void onEvent(
                Tuple6<Integer, Double, Double, Double, Double, Double> event,
                long eventTimestamp,
                WatermarkOutput output) {

            // Keep track of largest event timestamp seen so far.
            if (eventTimestamp > maxTs) {
                maxTs = eventTimestamp;
            }

            long watermark = maxTs - outOfOrdernessMs;

            emitMonotonic(
                    output,
                    watermark);
        }

        @Override
        public void onPeriodicEmit(
                WatermarkOutput output) {

            // Intentionally empty.
            //
            // This benchmark uses event-driven watermark emission.
        }
    }

    // ----------------------------------------------------------------------
    // Adaptive watermark generator
    // ----------------------------------------------------------------------

    /**
     * Adaptive watermark logic:
     *
     * EWMA delay:
     *
     * mu_t =
     * alpha * delay_t
     * +
     * (1-alpha) * mu_(t-1)
     *
     * EWMA absolute deviation:
     *
     * sg_t =
     * alpha * |delay_t - mu_t|
     * +
     * (1-alpha) * sg_(t-1)
     *
     * Adaptive tolerance:
     *
     * L_t = clamp(mu_t + K * sg_t, LMIN, LMAX)
     *
     * Watermark:
     *
     * WM_t =
     * maxEventTimestamp
     * -
     * L_t
     */
    static final class AdaptiveWatermarkGenerator
            extends MonotonicWatermarkGenerator<Tuple6<Integer, Double, Double, Double, Double, Double>> {

        private final double alpha;
        private final double k;
        private final double lmin;
        private final double lmax;

        private double mu = 0.5;
        private double sg = 0.2;

        private long maxTs = Long.MIN_VALUE;

        private double currentL;

        AdaptiveWatermarkGenerator() {
            this(
                    CFG.ALPHA,
                    CFG.K,
                    CFG.LMIN,
                    CFG.LMAX);
        }

        AdaptiveWatermarkGenerator(
                Double alpha,
                Double k,
                Double lmin,
                Double lmax) {

            this.alpha = alpha == null
                    ? CFG.ALPHA
                    : alpha;

            this.k = k == null
                    ? CFG.K
                    : k;

            this.lmin = lmin == null
                    ? CFG.LMIN
                    : lmin;

            this.lmax = lmax == null
                    ? CFG.LMAX
                    : lmax;

            this.currentL = this.lmin;
        }

        @Override
        public void onEvent(
                Tuple6<Integer, Double, Double, Double, Double, Double> event,
                long eventTimestamp,
                WatermarkOutput output) {

            // --------------------------------------------------------------
            // Observed network/arrival delay
            // --------------------------------------------------------------

            double delay = event.f4;

            // --------------------------------------------------------------
            // EWMA mean
            // --------------------------------------------------------------

            mu = alpha * delay
                    + (1.0 - alpha) * mu;

            // --------------------------------------------------------------
            // EWMA absolute deviation
            // --------------------------------------------------------------

            sg = alpha
                    * Math.abs(delay - mu)
                    + (1.0 - alpha) * sg;

            // --------------------------------------------------------------
            // Adaptive lateness tolerance
            // --------------------------------------------------------------

            double v = mu + k * sg;

            currentL = Math.max(
                    lmin,
                    Math.min(
                            lmax,
                            v));

            // --------------------------------------------------------------
            // Largest event timestamp observed
            // --------------------------------------------------------------

            if (eventTimestamp > maxTs) {
                maxTs = eventTimestamp;
            }

            // --------------------------------------------------------------
            // Adaptive watermark
            // --------------------------------------------------------------

            long watermark = (long) (maxTs
                    - currentL * 1000.0);

            // --------------------------------------------------------------
            // IMPORTANT:
            //
            // Watermarks can never move backwards.
            // --------------------------------------------------------------

            emitMonotonic(
                    output,
                    watermark);
        }

        @Override
        public void onPeriodicEmit(
                WatermarkOutput output) {

            // Intentionally empty.
            //
            // Event-driven watermark emission is used.
        }

        double getCurrentL() {
            return currentL;
        }
    }

    // ----------------------------------------------------------------------
    // Window aggregation
    // ----------------------------------------------------------------------

    static final class SensorWindowAggregator
            extends
            ProcessWindowFunction<Tuple6<Integer, Double, Double, Double, Double, Double>, Tuple5<Integer, Double, Double, Double, Integer>, Integer, TimeWindow> {

        @Override
        public void process(
                Integer key,
                Context context,
                Iterable<Tuple6<Integer, Double, Double, Double, Double, Double>> elements,
                Collector<Tuple5<Integer, Double, Double, Double, Integer>> out) {

            int count = 0;

            double sumTemp = 0.0;
            double sumHum = 0.0;

            for (Tuple6<Integer, Double, Double, Double, Double, Double> el : elements) {

                count++;

                sumTemp += el.f2;
                sumHum += el.f3;
            }

            if (count == 0) {
                return;
            }

            double winEndS = context.window().getEnd()
                    / 1000.0;

            out.collect(
                    new Tuple5<>(
                            key,
                            winEndS,
                            sumTemp / count,
                            sumHum / count,
                            count));
        }
    }

    // ----------------------------------------------------------------------
    // 3. Execution pipeline & evaluation metrics
    // ----------------------------------------------------------------------

    static OutputAndTime runFlinkPipeline(
            TelemetryRecord[] data,
            String strategyName,
            Integer checkpointIntervalS,
            Path checkpointDir) throws Exception {

        // --------------------------------------------------------------
        // Flink configuration
        // --------------------------------------------------------------

        Configuration flinkConfig = new Configuration();

        if (checkpointIntervalS != null
                && checkpointDir != null) {

            flinkConfig.set(
                    CheckpointingOptions.CHECKPOINT_STORAGE,
                    "filesystem");

            flinkConfig.set(
                    CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                    checkpointDir
                            .toAbsolutePath()
                            .toUri()
                            .toString());
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment
                .getExecutionEnvironment(
                        flinkConfig);

        // Single parallelism keeps this benchmark deterministic
        // and makes the single-source watermark sequence easier to analyze.
        env.setParallelism(1);

        // --------------------------------------------------------------
        // Optional processing-time watermark interval
        // --------------------------------------------------------------
        //
        // Retained for CLI compatibility.
        //
        // The benchmark's actual custom watermark generators do NOT rely
        // on periodic emission.
        // --------------------------------------------------------------

        if (WM_INTERVAL_MS != null) {

            env.getConfig()
                    .setAutoWatermarkInterval(
                            WM_INTERVAL_MS);
        }

        // --------------------------------------------------------------
        // Checkpointing
        // --------------------------------------------------------------

        if (checkpointIntervalS != null
                && checkpointDir != null) {

            env.enableCheckpointing(
                    checkpointIntervalS * 1000L,
                    CheckpointingMode.EXACTLY_ONCE);

            CheckpointConfig checkpointConfig = env.getCheckpointConfig();

            checkpointConfig
                    .setExternalizedCheckpointRetention(
                            ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        }

        // --------------------------------------------------------------
        // Convert generated records into Flink tuples
        // --------------------------------------------------------------

        List<Tuple6<Integer, Double, Double, Double, Double, Double>> records = new ArrayList<>(data.length);

        for (TelemetryRecord r : data) {

            records.add(
                    new Tuple6<>(
                            r.sensorId,
                            r.eventTimestamp,
                            r.temperature,
                            r.humidity,
                            r.delay,
                            r.arrivalTimestamp));
        }

        TypeInformation<Tuple6<Integer, Double, Double, Double, Double, Double>> typeInfo = Types.TUPLE(
                Types.INT,
                Types.DOUBLE,
                Types.DOUBLE,
                Types.DOUBLE,
                Types.DOUBLE,
                Types.DOUBLE);

        // --------------------------------------------------------------
        // Source
        // --------------------------------------------------------------

        DataStream<Tuple6<Integer, Double, Double, Double, Double, Double>> ds = env.fromData(
                records,
                typeInfo);

        // --------------------------------------------------------------
        // Watermark strategy
        // --------------------------------------------------------------

        WatermarkStrategy<Tuple6<Integer, Double, Double, Double, Double, Double>> wmStrategy;

        // ==============================================================
        // STATIC
        // ==============================================================

        if (strategyName.startsWith("Static")) {

            double L = Double.parseDouble(
                    strategyName
                            .split(" ")[1]
                            .replace("s", ""));

            wmStrategy = WatermarkStrategy
                    .<Tuple6<Integer, Double, Double, Double, Double, Double>>forGenerator(
                            new WatermarkGeneratorSupplier<Tuple6<Integer, Double, Double, Double, Double, Double>>() {

                                @Override
                                public WatermarkGenerator<Tuple6<Integer, Double, Double, Double, Double, Double>> createWatermarkGenerator(
                                        Context context) {

                                    return new StaticWatermarkGenerator(
                                            L);
                                }
                            })
                    .withTimestampAssigner(
                            new TelemetryTimestampAssigner());
        }

        // ==============================================================
        // ADAPTIVE
        // ==============================================================

        else {

            wmStrategy = WatermarkStrategy
                    .<Tuple6<Integer, Double, Double, Double, Double, Double>>forGenerator(
                            new WatermarkGeneratorSupplier<Tuple6<Integer, Double, Double, Double, Double, Double>>() {

                                @Override
                                public WatermarkGenerator<Tuple6<Integer, Double, Double, Double, Double, Double>> createWatermarkGenerator(
                                        Context context) {

                                    return new AdaptiveWatermarkGenerator();
                                }
                            })
                    .withTimestampAssigner(
                            new TelemetryTimestampAssigner());
        }

        // --------------------------------------------------------------
        // Assign event timestamps and watermarks
        // --------------------------------------------------------------

        DataStream<Tuple6<Integer, Double, Double, Double, Double, Double>> watermarked = ds
                .assignTimestampsAndWatermarks(
                        wmStrategy);

        // --------------------------------------------------------------
        // Event-time tumbling windows
        // --------------------------------------------------------------

        DataStream<Tuple5<Integer, Double, Double, Double, Integer>> results =

                watermarked
                        .keyBy(x -> x.f0)
                        .window(
                                TumblingEventTimeWindows.of(
                                        java.time.Duration
                                                .ofSeconds(
                                                        CFG.WIN)))
                        .process(
                                new SensorWindowAggregator());

        // --------------------------------------------------------------
        // Execute
        // --------------------------------------------------------------

        long t0 = System.nanoTime();

        List<Tuple5<Integer, Double, Double, Double, Integer>> outputRecords = new ArrayList<>();

        try (
                CloseableIterator<Tuple5<Integer, Double, Double, Double, Integer>> it = results.executeAndCollect()) {

            while (it.hasNext()) {
                outputRecords.add(
                        it.next());
            }
        }

        double execTime = (System.nanoTime()
                - t0)
                / 1_000_000_000.0;

        return new OutputAndTime(
                outputRecords,
                execTime);
    }

    // ----------------------------------------------------------------------
    // Evaluation metrics
    // ----------------------------------------------------------------------

    static EvaluationMetrics evaluateFlinkMetrics(
            TelemetryRecord[] data,
            List<Tuple5<Integer, Double, Double, Double, Integer>> flinkOutputs) {

        int S = CFG.S;
        int WIN = CFG.WIN;

        Map<Long, GroundTruth> truth = new HashMap<>();

        int maxW = -1;

        // --------------------------------------------------------------
        // Build ground truth
        // --------------------------------------------------------------

        for (TelemetryRecord r : data) {

            int w = (int) Math.floor(
                    r.eventTimestamp
                            / WIN);

            maxW = Math.max(
                    maxW,
                    w);

            long key = (((long) r.sensorId) << 32)
                    ^ (w & 0xffffffffL);

            GroundTruth g = truth.computeIfAbsent(
                    key,
                    k -> new GroundTruth());

            g.count++;
            g.sumTemp += r.temperature;
            g.sumHum += r.humidity;
        }

        // --------------------------------------------------------------
        // Convert Flink outputs to lookup map
        // --------------------------------------------------------------

        Map<Long, Tuple5<Integer, Double, Double, Double, Integer>> flinkMap = new HashMap<>();

        for (Tuple5<Integer, Double, Double, Double, Integer> rec : flinkOutputs) {

            int w = (int) Math.round(
                    rec.f1 / WIN)
                    - 1;

            long key = (((long) rec.f0) << 32)
                    ^ (w & 0xffffffffL);

            flinkMap.put(
                    key,
                    rec);
        }

        // --------------------------------------------------------------
        // Compare ground truth against Flink result
        // --------------------------------------------------------------

        int totalWindows = truth.size();

        int matchedOk = 0;

        long capturedEvents = 0;

        for (Map.Entry<Long, GroundTruth> entry : truth.entrySet()) {

            GroundTruth g = entry.getValue();

            Tuple5<Integer, Double, Double, Double, Integer> rec = flinkMap.get(
                    entry.getKey());

            if (rec == null) {
                continue;
            }

            capturedEvents += rec.f4;

            double gtTemp = g.sumTemp / g.count;

            double gtHum = g.sumHum / g.count;

            if (Math.abs(
                    rec.f2 - gtTemp) < CFG.TOL
                    &&
                    Math.abs(
                            rec.f3 - gtHum) < CFG.TOL) {

                matchedOk++;
            }
        }

        // --------------------------------------------------------------
        // Late drops
        // --------------------------------------------------------------

        int lateDrops = data.length
                - (int) capturedEvents;

        // --------------------------------------------------------------
        // Accuracy
        // --------------------------------------------------------------

        double accuracy = totalWindows == 0
                ? 0.0
                : 100.0
                        * matchedOk
                        / totalWindows;

        return new EvaluationMetrics(
                lateDrops,
                accuracy);
    }

    static final class GroundTruth {

        int count;

        double sumTemp;
        double sumHum;
    }

    // ----------------------------------------------------------------------
    // 4. Benchmarks E1-E3
    // ----------------------------------------------------------------------

    static List<MetricRow> runBenchmarks()
            throws Exception {

        List<MetricRow> rows = new ArrayList<>();

        long tStart = System.nanoTime();

        for (int scenIdx = 0; scenIdx < SCENARIO_NAMES.length; scenIdx++) {

            String scen = SCENARIO_NAMES[scenIdx];

            double p = SCENARIO_P[scenIdx];

            for (int run = 0; run < CFG.RUNS; run++) {

                TelemetryRecord[] d = generate(
                        p,
                        100L * run + 7L);

                for (String s : STRATS) {

                    OutputAndTime result = runFlinkPipeline(
                            d,
                            s,
                            null,
                            null);

                    EvaluationMetrics metrics = evaluateFlinkMetrics(
                            d,
                            result.records);

                    MetricRow row = new MetricRow();

                    row.scenario = scen;

                    row.strategy = s;

                    row.run = run;

                    row.latency = result.seconds;

                    row.lateDrops = metrics.lateDrops;

                    row.accuracy = metrics.accuracy;

                    rows.add(row);

                    System.out.printf(
                            Locale.US,
                            "  [%s] run %d %-10s " +
                                    "drops=%7d " +
                                    "acc=%6.2f%% " +
                                    "t=%6.2fs%n",
                            scen,
                            run,
                            s,
                            metrics.lateDrops,
                            metrics.accuracy,
                            result.seconds);
                }
            }

            double elapsed = (System.nanoTime()
                    - tStart)
                    / 1_000_000_000.0;

            System.out.printf(
                    Locale.US,
                    "Completed scenario '%s' in %.2fs%n",
                    scen,
                    elapsed);
        }

        return rows;
    }

    // ----------------------------------------------------------------------
    // Summary
    // ----------------------------------------------------------------------

    static List<SummaryRow> summarize(
            List<MetricRow> rows) {

        Map<String, List<MetricRow>> groups = new LinkedHashMap<>();

        for (String scen : SCENARIO_NAMES) {

            for (String strat : STRATS) {

                groups.put(
                        scen + "\u0000" + strat,
                        new ArrayList<>());
            }
        }

        for (MetricRow row : rows) {

            groups.computeIfAbsent(
                    row.scenario
                            + "\u0000"
                            + row.strategy,
                    k -> new ArrayList<>()).add(row);
        }

        List<SummaryRow> summary = new ArrayList<>();

        for (String scen : SCENARIO_NAMES) {

            for (String strat : STRATS) {

                List<MetricRow> g = groups.get(
                        scen
                                + "\u0000"
                                + strat);

                if (g == null
                        || g.isEmpty()) {
                    continue;
                }

                SummaryRow s = new SummaryRow();

                s.scenario = scen;

                s.strategy = strat;

                s.lateDrops = round(
                        g.stream()
                                .mapToDouble(
                                        x -> x.lateDrops)
                                .average()
                                .orElse(0.0),
                        2);

                s.accuracy = round(
                        g.stream()
                                .mapToDouble(
                                        x -> x.accuracy)
                                .average()
                                .orElse(0.0),
                        2);

                s.latency = round(
                        g.stream()
                                .mapToDouble(
                                        x -> x.latency)
                                .average()
                                .orElse(0.0),
                        2);

                summary.add(s);
            }
        }

        return summary;
    }

    // ----------------------------------------------------------------------
    // 5. E4 visualization
    // ----------------------------------------------------------------------

    static List<TrajectoryRow> plotE4(
            List<SummaryRow> summary,
            Path outDir)
            throws Exception {

        Map<String, SummaryRow> high = new HashMap<>();

        for (SummaryRow r : summary) {

            if ("E3 high".equals(r.scenario)) {

                high.put(
                        r.strategy,
                        r);
            }
        }

        String[] labels = STRATS.toArray(
                new String[0]);

        double[] late = new double[labels.length];

        double[] acc = new double[labels.length];

        double[] lat = new double[labels.length];

        for (int i = 0; i < labels.length; i++) {

            SummaryRow r = high.get(labels[i]);

            late[i] = r == null
                    ? 0.0
                    : r.lateDrops;

            acc[i] = r == null
                    ? 0.0
                    : r.accuracy;

            lat[i] = r == null
                    ? 0.0
                    : r.latency;
        }

        // --------------------------------------------------------------
        // Late-data drops
        // --------------------------------------------------------------

        CategoryChart c1 = new CategoryChartBuilder()
                .width(360)
                .height(260)
                .title("Late-data drops")
                .xAxisTitle("")
                .yAxisTitle("")
                .build();

        // --------------------------------------------------------------
        // Window accuracy
        // --------------------------------------------------------------

        CategoryChart c2 = new CategoryChartBuilder()
                .width(360)
                .height(260)
                .title("Window accuracy (%)")
                .xAxisTitle("")
                .yAxisTitle("")
                .build();

        // --------------------------------------------------------------
        // Runtime
        // --------------------------------------------------------------

        CategoryChart c3 = new CategoryChartBuilder()
                .width(360)
                .height(260)
                .title("Pipeline runtime (s)")
                .xAxisTitle("")
                .yAxisTitle("")
                .build();

        configureCategory(c1);
        configureCategory(c2);
        configureCategory(c3);

        c1.addSeries(
                "Late-data drops",
                Arrays.asList(labels),
                toList(late));

        c2.addSeries(
                "Window accuracy (%)",
                Arrays.asList(labels),
                toList(acc));

        c3.addSeries(
                "Pipeline runtime (s)",
                Arrays.asList(labels),
                toList(lat));

        Path p1 = outDir.resolve(
                "_tmp_bars_1.png");

        Path p2 = outDir.resolve(
                "_tmp_bars_2.png");

        Path p3 = outDir.resolve(
                "_tmp_bars_3.png");

        BitmapEncoder.saveBitmap(
                c1,
                p1.toString(),
                BitmapFormat.PNG);

        BitmapEncoder.saveBitmap(
                c2,
                p2.toString(),
                BitmapFormat.PNG);

        BitmapEncoder.saveBitmap(
                c3,
                p3.toString(),
                BitmapFormat.PNG);

        BufferedImage i1 = ImageIO.read(
                p1.toFile());

        BufferedImage i2 = ImageIO.read(
                p2.toFile());

        BufferedImage i3 = ImageIO.read(
                p3.toFile());

        BufferedImage combined = new BufferedImage(
                i1.getWidth()
                        + i2.getWidth()
                        + i3.getWidth(),
                Math.max(
                        i1.getHeight(),
                        Math.max(
                                i2.getHeight(),
                                i3.getHeight())),
                BufferedImage.TYPE_INT_RGB);

        java.awt.Graphics2D g = combined.createGraphics();

        g.drawImage(
                i1,
                0,
                0,
                null);

        g.drawImage(
                i2,
                i1.getWidth(),
                0,
                null);

        g.drawImage(
                i3,
                i1.getWidth()
                        + i2.getWidth(),
                0,
                null);

        g.dispose();

        ImageIO.write(
                combined,
                "png",
                outDir
                        .resolve(
                                "fig_bars_pyflink.png")
                        .toFile());

        Files.deleteIfExists(p1);
        Files.deleteIfExists(p2);
        Files.deleteIfExists(p3);

        // --------------------------------------------------------------
        // Adaptive L_t trajectory
        // --------------------------------------------------------------

        TelemetryRecord[] sample = generate(
                0.25,
                7L);

        double mu = 0.5;
        double sg = 0.2;

        double[] ltVals = new double[sample.length];

        double[] tMin = new double[sample.length];

        for (int i = 0; i < sample.length; i++) {

            double xD = sample[i].delay;

            mu = CFG.ALPHA * xD
                    + (1.0 - CFG.ALPHA)
                            * mu;

            sg = CFG.ALPHA
                    * Math.abs(
                            xD - mu)
                    + (1.0 - CFG.ALPHA)
                            * sg;

            double v = mu + CFG.K * sg;

            ltVals[i] = Math.max(
                    CFG.LMIN,
                    Math.min(
                            CFG.LMAX,
                            v));

            tMin[i] = sample[i].arrivalTimestamp
                    / 60.0;
        }

        // --------------------------------------------------------------
        // Equivalent of:
        //
        // np.digitize(..., bins)
        // followed by groupby mean
        // --------------------------------------------------------------

        TreeMap<Integer, MeanAccumulator> bins = new TreeMap<>();

        for (int i = 0; i < sample.length; i++) {

            int bin = (int) Math.floor(
                    tMin[i] / 0.5);

            bins.computeIfAbsent(
                    bin,
                    k -> new MeanAccumulator()).add(
                            ltVals[i]);
        }

        double[] xAxis = new double[bins.size()];

        double[] yAxis = new double[bins.size()];

        int q = 0;

        List<TrajectoryRow> trajectory = new ArrayList<>();

        for (Map.Entry<Integer, MeanAccumulator> e : bins.entrySet()) {

            double x = e.getKey()
                    * 0.5;

            double y = e.getValue()
                    .mean();

            xAxis[q] = x;

            yAxis[q] = y;

            trajectory.add(
                    new TrajectoryRow(
                            x,
                            y));

            q++;
        }

        XYChart chart = new XYChartBuilder()
                .width(650)
                .height(320)
                .title("")
                .xAxisTitle("Time (min)")
                .yAxisTitle("Tolerance (s)")
                .build();

        chart.getStyler()
                .setLegendPosition(
                        Styler.LegendPosition.OutsideS);

        chart.getStyler()
                .setMarkerSize(4);

        chart.addSeries(
                "Adaptive L_t",
                xAxis,
                yAxis);

        double[] staticX = {
                xAxis.length == 0
                        ? 0
                        : xAxis[0],

                xAxis.length == 0
                        ? 0
                        : xAxis[xAxis.length - 1]
        };

        chart.addSeries(
                "Static 5 s",
                staticX,
                new double[] {
                        5.0,
                        5.0
                });

        BitmapEncoder.saveBitmap(
                chart,
                outDir
                        .resolve(
                                "fig_adapt_pyflink.png")
                        .toString(),
                BitmapFormat.PNG);

        return trajectory;
    }

    static void configureCategory(
            CategoryChart c) {

        c.getStyler()
                .setLegendVisible(false);

        c.getStyler()
                .setXAxisLabelRotation(20);

        c.getStyler()
                .setPlotContentSize(.82);
    }

    static List<Double> toList(
            double[] x) {

        List<Double> l = new ArrayList<>(
                x.length);

        for (double v : x) {
            l.add(v);
        }

        return l;
    }

    static final class MeanAccumulator {

        double sum;
        int n;

        void add(double x) {
            sum += x;
            n++;
        }

        double mean() {
            return n == 0
                    ? 0.0
                    : sum / n;
        }
    }

    // ----------------------------------------------------------------------
    // 6. E5 checkpointing overhead
    // ----------------------------------------------------------------------

    static CheckpointResult runE5(
            Path outDir)
            throws Exception {

        TelemetryRecord[] dE = generate(
                0.25,
                7L);

        Path tmpDir = Files.createTempDirectory(
                "flink_ckpt_");

        try {

            // ----------------------------------------------------------
            // Baseline
            // ----------------------------------------------------------

            OutputAndTime base = runFlinkPipeline(
                    dE,
                    "Static 5s",
                    null,
                    null);

            // ----------------------------------------------------------
            // 10-second checkpointing
            // ----------------------------------------------------------

            OutputAndTime cp10 = runFlinkPipeline(
                    dE,
                    "Static 5s",
                    10,
                    tmpDir);

            double overhead10 = 100.0
                    * (cp10.seconds
                            - base.seconds)
                    / base.seconds;

            // ----------------------------------------------------------
            // Summary table
            // ----------------------------------------------------------

            List<CheckpointTableRow> table = new ArrayList<>();

            table.add(
                    new CheckpointTableRow(
                            "Failure-free baseline",
                            round(
                                    base.seconds,
                                    2),
                            0.0));

            table.add(
                    new CheckpointTableRow(
                            "Failure-free + PyFlink Ckpt 10s",
                            round(
                                    cp10.seconds,
                                    2),
                            round(
                                    overhead10,
                                    1)));

            System.out.printf(
                    "%n%-45s %10s %14s%n",
                    "Config",
                    "Exec_s",
                    "Overhead_pct");

            for (CheckpointTableRow r : table) {

                System.out.printf(
                        Locale.US,
                        "%-45s %10.2f %14.1f%n",
                        r.config,
                        r.execS,
                        r.overheadPct);
            }

            // ----------------------------------------------------------
            // Checkpoint interval sweep
            // ----------------------------------------------------------

            int[] intervals = {
                    5,
                    10,
                    30,
                    60
            };

            List<IntervalOverheadRow> byInterval = new ArrayList<>();

            double[] x = new double[intervals.length];

            double[] y = new double[intervals.length];

            for (int i = 0; i < intervals.length; i++) {

                int iv = intervals[i];

                OutputAndTime r = runFlinkPipeline(
                        dE,
                        "Static 5s",
                        iv,
                        tmpDir);

                double ov = round(
                        100.0
                                * (r.seconds
                                        - base.seconds)
                                / base.seconds,
                        2);

                byInterval.add(
                        new IntervalOverheadRow(
                                iv,
                                ov));

                x[i] = iv;
                y[i] = ov;

                System.out.printf(
                        Locale.US,
                        "  ckpt interval %2ds " +
                                "-> overhead %.2f%%%n",
                        iv,
                        ov);
            }

            XYChart cpChart = new XYChartBuilder()
                    .width(600)
                    .height(320)
                    .title("")
                    .xAxisTitle(
                            "Checkpoint interval (s)")
                    .yAxisTitle(
                            "Overhead (%)")
                    .build();

            cpChart.addSeries(
                    "Overhead",
                    x,
                    y);

            BitmapEncoder.saveBitmap(
                    cpChart,
                    outDir
                            .resolve(
                                    "fig_cp_pyflink.png")
                            .toString(),
                    BitmapFormat.PNG);

            return new CheckpointResult(
                    table,
                    byInterval);

        } finally {

            deleteRecursively(
                    tmpDir);
        }
    }

    // ----------------------------------------------------------------------
    // CSV output
    // ----------------------------------------------------------------------

    static void writeMetricCsv(
            Path file,
            List<MetricRow> rows)
            throws IOException {

        try (
                BufferedWriter w = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8)) {

            w.write(
                    "scenario,strategy,run,latency,late_drops,accuracy\n");

            for (MetricRow r : rows) {

                w.write(
                        csv(r.scenario)
                                + ","
                                + csv(r.strategy)
                                + ","
                                + r.run
                                + ","
                                + r.latency
                                + ","
                                + r.lateDrops
                                + ","
                                + r.accuracy
                                + "\n");
            }
        }
    }

    static void writeSummaryCsv(
            Path file,
            List<SummaryRow> rows)
            throws IOException {

        try (
                BufferedWriter w = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8)) {

            w.write(
                    "scenario,strategy,late_drops,accuracy,latency\n");

            for (SummaryRow r : rows) {

                w.write(
                        csv(r.scenario)
                                + ","
                                + csv(r.strategy)
                                + ","
                                + r.lateDrops
                                + ","
                                + r.accuracy
                                + ","
                                + r.latency
                                + "\n");
            }
        }
    }

    static void writeCheckpointCsv(
            Path file,
            List<CheckpointTableRow> rows)
            throws IOException {

        try (
                BufferedWriter w = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8)) {

            w.write(
                    "Config,Exec_s,Overhead_pct\n");

            for (CheckpointTableRow r : rows) {

                w.write(
                        csv(r.config)
                                + ","
                                + r.execS
                                + ","
                                + r.overheadPct
                                + "\n");
            }
        }
    }

    static void writeIntervalCsv(
            Path file,
            List<IntervalOverheadRow> rows)
            throws IOException {

        try (
                BufferedWriter w = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8)) {

            w.write(
                    "interval_s,overhead_pct\n");

            for (IntervalOverheadRow r : rows) {

                w.write(
                        r.intervalS
                                + ","
                                + r.overheadPct
                                + "\n");
            }
        }
    }

    static String csv(String s) {

        if (s.indexOf(',') < 0
                && s.indexOf('"') < 0) {

            return s;
        }

        return "\""
                + s.replace(
                        "\"",
                        "\"\"")
                + "\"";
    }

    // ----------------------------------------------------------------------
    // JSON output
    // ----------------------------------------------------------------------

    static void writeResultsJson(
            Path file,
            List<MetricRow> raw,
            List<SummaryRow> summary,
            List<TrajectoryRow> trajectory,
            CheckpointResult e5)
            throws IOException {

        StringBuilder sb = new StringBuilder(
                1024
                        + raw.size() * 140);

        sb.append("{\n");

        sb.append("  \"config\": ")
                .append(
                        toJson(
                                CFG.asMap()))
                .append(",\n");

        sb.append("  \"raw\": ")
                .append(
                        toJson(
                                mapMetric(raw)))
                .append(",\n");

        sb.append("  \"summary\": ")
                .append(
                        toJson(
                                mapSummary(summary)))
                .append(",\n");

        sb.append(
                "  \"adaptive_trajectory\": ")
                .append(
                        toJson(
                                mapTrajectory(
                                        trajectory)));

        if (e5 != null) {

            sb.append(
                    ",\n  \"e5_overhead\": ")
                    .append(
                            toJson(
                                    mapCheckpoint(
                                            e5.table)));

            sb.append(
                    ",\n  \"e5_by_interval\": ")
                    .append(
                            toJson(
                                    mapInterval(
                                            e5.byInterval)));
        }

        sb.append("\n}\n");

        Files.write(
                file,
                sb.toString()
                        .getBytes(
                                StandardCharsets.UTF_8));
    }

    static List<Map<String, Object>> mapMetric(
            List<MetricRow> rows) {

        List<Map<String, Object>> a = new ArrayList<>();

        for (MetricRow r : rows) {
            a.add(r.asMap());
        }

        return a;
    }

    static List<Map<String, Object>> mapSummary(
            List<SummaryRow> rows) {

        List<Map<String, Object>> a = new ArrayList<>();

        for (SummaryRow r : rows) {
            a.add(r.asMap());
        }

        return a;
    }

    static List<Map<String, Object>> mapTrajectory(
            List<TrajectoryRow> rows) {

        List<Map<String, Object>> a = new ArrayList<>();

        for (TrajectoryRow r : rows) {
            a.add(r.asMap());
        }

        return a;
    }

    static List<Map<String, Object>> mapCheckpoint(
            List<CheckpointTableRow> rows) {

        List<Map<String, Object>> a = new ArrayList<>();

        for (CheckpointTableRow r : rows) {

            a.add(
                    r.asMap());
        }

        return a;
    }

    static List<Map<String, Object>> mapInterval(
            List<IntervalOverheadRow> rows) {

        List<Map<String, Object>> a = new ArrayList<>();

        for (IntervalOverheadRow r : rows) {

            a.add(
                    r.asMap());
        }

        return a;
    }

    @SuppressWarnings("unchecked")
    static String toJson(Object v) {

        if (v == null) {
            return "null";
        }

        if (v instanceof String) {

            return "\""
                    + jsonEscape(
                            (String) v)
                    + "\"";
        }

        if (v instanceof Number
                || v instanceof Boolean) {

            return String.valueOf(v);
        }

        if (v instanceof Map) {

            StringBuilder sb = new StringBuilder("{");

            boolean first = true;

            for (Map.Entry<Object, Object> e : ((Map<Object, Object>) v)
                    .entrySet()) {

                if (!first) {
                    sb.append(',');
                }

                first = false;

                sb.append(
                        "\n    ")
                        .append(
                                toJson(
                                        String.valueOf(
                                                e.getKey())))
                        .append(": ")
                        .append(
                                toJson(
                                        e.getValue()));
            }

            if (!first) {

                sb.append(
                        '\n');

                sb.append(
                        "  ");
            }

            return sb.append(
                    '}')
                    .toString();
        }

        if (v instanceof Iterable) {

            StringBuilder sb = new StringBuilder("[");

            boolean first = true;

            for (Object x : (Iterable<?>) v) {

                if (!first) {
                    sb.append(',');
                }

                first = false;

                sb.append(
                        '\n')
                        .append(
                                "    ")
                        .append(
                                toJson(x));
            }

            if (!first) {

                sb.append(
                        '\n');

                sb.append(
                        "  ");
            }

            return sb.append(
                    ']')
                    .toString();
        }

        if (v.getClass().isArray()) {

            StringBuilder sb = new StringBuilder("[");

            int n = java.lang.reflect.Array
                    .getLength(v);

            for (int i = 0; i < n; i++) {

                if (i > 0) {
                    sb.append(',');
                }

                sb.append(
                        toJson(
                                java.lang.reflect.Array
                                        .get(
                                                v,
                                                i)));
            }

            return sb.append(
                    ']')
                    .toString();
        }

        return "\""
                + jsonEscape(
                        String.valueOf(v))
                + "\"";
    }

    static String jsonEscape(
            String s) {

        return s
                .replace(
                        "\\",
                        "\\\\")
                .replace(
                        "\"",
                        "\\\"")
                .replace(
                        "\n",
                        "\\n")
                .replace(
                        "\r",
                        "\\r")
                .replace(
                        "\t",
                        "\\t");
    }

    // ----------------------------------------------------------------------
    // CLI
    // ----------------------------------------------------------------------

    static final class Args {

        boolean quick = false;

        Integer runs = null;

        Path outDir = Paths.get(
                "flink_results");

        Integer wmIntervalMs = null;

        boolean skipE5 = false;
    }

    static Args parseArgs(
            String[] args) {

        Args a = new Args();

        for (int i = 0; i < args.length; i++) {

            switch (args[i]) {

                case "--quick":

                    a.quick = true;

                    break;

                case "--runs":

                    if (++i >= args.length) {

                        throw new IllegalArgumentException(
                                "Missing value for --runs");
                    }

                    a.runs = Integer.parseInt(
                            args[i]);

                    break;

                case "--out-dir":

                    if (++i >= args.length) {

                        throw new IllegalArgumentException(
                                "Missing value for --out-dir");
                    }

                    a.outDir = Paths.get(
                            args[i]);

                    break;

                case "--wm-interval-ms":

                    if (++i >= args.length) {

                        throw new IllegalArgumentException(
                                "Missing value for --wm-interval-ms");
                    }

                    a.wmIntervalMs = Integer.parseInt(
                            args[i]);

                    break;

                case "--skip-e5":

                    a.skipE5 = true;

                    break;

                default:

                    throw new IllegalArgumentException(
                            "Unknown argument: "
                                    + args[i]);
            }
        }

        return a;
    }

    // ----------------------------------------------------------------------
    // Results map
    // ----------------------------------------------------------------------

    static Map<String, Object> resultsAsMap(
            List<MetricRow> raw,
            List<SummaryRow> summary,
            List<TrajectoryRow> trajectory,
            CheckpointResult e5) {

        Map<String, Object> m = new LinkedHashMap<>();

        m.put(
                "config",
                CFG.asMap());

        m.put(
                "raw",
                mapMetric(raw));

        m.put(
                "summary",
                mapSummary(summary));

        m.put(
                "adaptive_trajectory",
                mapTrajectory(trajectory));

        if (e5 != null) {

            m.put(
                    "e5_overhead",
                    mapCheckpoint(
                            e5.table));

            m.put(
                    "e5_by_interval",
                    mapInterval(
                            e5.byInterval));
        }

        return m;
    }

    // ----------------------------------------------------------------------
    // Main
    // ----------------------------------------------------------------------

    public static void main(
            String[] args)
            throws Exception {

        Args a = parseArgs(args);

        // --------------------------------------------------------------
        // CLI configuration
        // --------------------------------------------------------------

        if (a.quick) {
            CFG.quick();
        }

        if (a.runs != null) {
            CFG.RUNS = a.runs;
        }

        WM_INTERVAL_MS = a.wmIntervalMs;

        buildStrats();

        Files.createDirectories(
                a.outDir);

        // --------------------------------------------------------------
        // Startup information
        // --------------------------------------------------------------

        System.out.println(
                "Environment initialized. "
                        + "Flink configuration ready.");

        System.out.println(
                "Watermark mode: EVENT-DRIVEN");

        System.out.println(
                "Static watermark strategy: "
                        + "max event timestamp seen - fixed lateness");

        System.out.println(
                "Adaptive watermark strategy: "
                        + "max event timestamp seen - adaptive L_t");

        System.out.println(
                "Config: "
                        + CFG.asMap());

        if (WM_INTERVAL_MS != null) {

            System.out.println(
                    "Optional Flink auto watermark interval: "
                            + WM_INTERVAL_MS
                            + " ms");

            System.out.println(
                    "NOTE: custom benchmark watermarks "
                            + "are emitted from onEvent().");
        }

        System.out.println();

        // --------------------------------------------------------------
        // Dataset sanity test
        // --------------------------------------------------------------

        TelemetryRecord[] dfTest = generate(
                0.25,
                1L);

        System.out.printf(
                "Generated test dataset containing %,d events.%n%n",
                dfTest.length);

        // --------------------------------------------------------------
        // E1-E3
        // --------------------------------------------------------------

        System.out.println(
                "=== E1-E3: benchmarks ===");

        List<MetricRow> R = runBenchmarks();

        List<SummaryRow> summary = summarize(R);

        // --------------------------------------------------------------
        // Summary
        // --------------------------------------------------------------

        System.out.println(
                "\nSummary (means over runs):");

        for (SummaryRow r : summary) {

            System.out.printf(
                    Locale.US,
                    "%-12s %-12s " +
                            "drops=%10.2f " +
                            "acc=%8.2f " +
                            "latency=%8.2fs%n",
                    r.scenario,
                    r.strategy,
                    r.lateDrops,
                    r.accuracy,
                    r.latency);
        }

        // --------------------------------------------------------------
        // CSV
        // --------------------------------------------------------------

        writeMetricCsv(
                a.outDir.resolve(
                        "benchmark_raw.csv"),
                R);

        writeSummaryCsv(
                a.outDir.resolve(
                        "benchmark_summary.csv"),
                summary);

        // --------------------------------------------------------------
        // E4
        // --------------------------------------------------------------

        System.out.println(
                "\n=== E4: plots ===");

        List<TrajectoryRow> traj = plotE4(
                summary,
                a.outDir);

        System.out.println(
                "Saved fig_bars_pyflink.png "
                        + "and fig_adapt_pyflink.png to "
                        + a.outDir);

        // --------------------------------------------------------------
        // E5
        // --------------------------------------------------------------

        CheckpointResult e5 = null;

        if (!a.skipE5) {

            System.out.println(
                    "\n=== E5: checkpointing overhead ===");

            e5 = runE5(
                    a.outDir);

            writeCheckpointCsv(
                    a.outDir.resolve(
                            "e5_checkpoint_overhead.csv"),
                    e5.table);

            writeIntervalCsv(
                    a.outDir.resolve(
                            "e5_overhead_by_interval.csv"),
                    e5.byInterval);

            Map<Integer, Double> ov = new LinkedHashMap<>();

            for (IntervalOverheadRow r : e5.byInterval) {

                ov.put(
                        r.intervalS,
                        r.overheadPct);
            }

            System.out.println(
                    "Overhead by interval: "
                            + ov);
        }

        // --------------------------------------------------------------
        // Final JSON
        // --------------------------------------------------------------

        writeResultsJson(
                a.outDir.resolve(
                        "results.json"),
                R,
                summary,
                traj,
                e5);

        System.out.println(
                "\nAll results written to: "
                        + a.outDir
                                .toAbsolutePath());
    }

    // ----------------------------------------------------------------------
    // Helpers
    // ----------------------------------------------------------------------

    static double round(
            double x,
            int places) {

        double p = Math.pow(
                10.0,
                places);

        return Math.round(
                x * p) / p;
    }

    static void deleteRecursively(
            Path root)
            throws IOException {

        if (!Files.exists(root)) {
            return;
        }

        try (
                java.util.stream.Stream<Path> stream = Files.walk(root)) {

            stream
                    .sorted(
                            Comparator.reverseOrder())
                    .forEach(
                            p -> {

                                try {

                                    Files.deleteIfExists(
                                            p);

                                } catch (IOException e) {

                                    throw new RuntimeException(
                                            e);
                                }
                            });
        }
    }
}