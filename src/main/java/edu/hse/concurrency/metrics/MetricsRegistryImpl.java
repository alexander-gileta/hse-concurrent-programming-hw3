package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final Object registryLock = new Object();
    private final Map<MetricId, Entry> metrics = new HashMap<>();
    private final Map<String, long[]> timerBounds = new HashMap<>();
    private volatile Entry latest;
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total");
        }
        return (Counter) register(id, MetricType.COUNTER, null, CounterImpl::new);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Invalid gauge name suffix");
        }
        return (Gauge) register(id, MetricType.GAUGE, null, GaugeImpl::new);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        long[] bounds = Objects.requireNonNull(upperBoundsNanos).clone();
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds");
        }
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("Timer must have 1 to 20 bounds");
        }
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) {
                throw new IllegalArgumentException("Timer bounds must be nonnegative and strictly increasing");
            }
            previous = bound;
        }
        return (Timer) register(id, MetricType.TIMER, bounds, () -> new TimerImpl(bounds));
    }

    private Object register(MetricId id, MetricType type, long[] bounds, Supplier<?> factory) {
        Object metric;
        synchronized (registryLock) {
            if (type == MetricType.TIMER) {
                long[] existingBounds = timerBounds.get(id.name());
                if (existingBounds != null && !Arrays.equals(existingBounds, bounds)) {
                    throw new IllegalArgumentException("Different bounds for timer " + id.name());
                }
            }
            Entry existing = metrics.get(id);
            if (existing != null) {
                return existing.metric();
            }
            metric = factory.get();
            if (type == MetricType.TIMER) {
                timerBounds.putIfAbsent(id.name(), bounds);
            }
            Entry entry = new Entry(id, type, metric, latest);
            metrics.put(id, entry);
            latest = entry;
        }
        for (Subscription subscription : subscriptions) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
        return metric;
    }

    @Override
    public String scrape() {
        Entry head = latest;
        Map<String, List<Entry>> families = new LinkedHashMap<>();
        for (Entry entry = head; entry != null; entry = entry.previous()) {
            families.computeIfAbsent(entry.id().name(), key -> new ArrayList<>()).add(entry);
        }
        StringBuilder result = new StringBuilder();
        for (var family : families.entrySet()) {
            String type = switch (family.getValue().getFirst().type()) {
                case COUNTER -> "counter";
                case GAUGE -> "gauge";
                case TIMER -> "histogram";
            };
            result.append("# TYPE ").append(family.getKey()).append(' ').append(type).append('\n');
            for (Entry entry : family.getValue()) {
                MetricId id = entry.id();
                switch (entry.type()) {
                    case COUNTER -> appendSample(result, id.name(), id.tags(), null,
                            Long.toString(((Counter) entry.metric()).count()));
                    case GAUGE -> appendSample(result, id.name(), id.tags(), null,
                            Long.toString(((Gauge) entry.metric()).get()));
                    case TIMER -> appendTimer(result, id, (TimerImpl) entry.metric());
                }
            }
        }
        return result.toString();
    }

    private static void appendTimer(StringBuilder result, MetricId id, TimerImpl timer) {
        TimerSnapshot snapshot = timer.snapshot();
        String name = id.name();
        for (int i = 0; i < timer.bounds.length; i++) {
            appendSample(result, name + "_bucket", id.tags(), seconds(timer.bounds[i]),
                    Long.toString(snapshot.cumulativeBuckets().get(i)));
        }
        appendSample(result, name + "_bucket", id.tags(), "+Inf",
                Long.toString(snapshot.cumulativeBuckets().get(timer.bounds.length)));
        appendSample(result, name + "_count", id.tags(), null, Long.toString(snapshot.count()));
        appendSample(result, name + "_sum", id.tags(), null, seconds(snapshot.totalNanos()));
    }

    private static void appendSample(StringBuilder result, String name, Map<String, String> tags,
                                     String bound, String value) {
        result.append(name);
        if (!tags.isEmpty() || bound != null) {
            result.append('{');
            boolean first = true;
            for (var tag : tags.entrySet()) {
                if (!first) {
                    result.append(',');
                }
                result.append(tag.getKey()).append("=\"").append(escape(tag.getValue())).append('"');
                first = false;
            }
            if (bound != null) {
                if (!first) {
                    result.append(',');
                }
                result.append("le=\"").append(bound).append('"');
            }
            result.append('}');
        }
        result.append(' ').append(value).append('\n');
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Subscription subscription = new Subscription(Objects.requireNonNull(listener));
        subscriptions.add(subscription);
        return subscription;
    }

    private record Entry(MetricId id, MetricType type, Object metric, Entry previous) {
    }

    private final class Subscription implements Registration {
        private final RegistrationListener listener;

        private Subscription(RegistrationListener listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            subscriptions.remove(this);
        }
    }

    private static final class CounterImpl implements Counter {
        private final LongAdder value = new LongAdder();

        @Override
        public void increment() {
            value.increment();
        }

        @Override
        public long count() {
            return value.sum();
        }
    }

    private static final class GaugeImpl implements Gauge {
        private final AtomicLong value = new AtomicLong();

        @Override
        public void set(long value) {
            this.value.set(value);
        }

        @Override
        public long get() {
            return value.get();
        }
    }

    private static final class TimerImpl implements Timer {
        private final long[] bounds;
        private final AtomicReference<TimerSnapshot> state;

        private TimerImpl(long[] bounds) {
            this.bounds = bounds;
            state = new AtomicReference<>(new TimerSnapshot(0, 0, 0,
                    Collections.nCopies(bounds.length + 1, 0L)));
        }

        @Override
        public void record(long nanos) {
            if (nanos < 0) {
                throw new IllegalArgumentException("Negative duration");
            }
            TimerSnapshot previous;
            TimerSnapshot next;
            do {
                previous = state.get();
                List<Long> buckets = new ArrayList<>(previous.cumulativeBuckets());
                for (int i = 0; i < bounds.length; i++) {
                    if (nanos <= bounds[i]) {
                        buckets.set(i, buckets.get(i) + 1);
                    }
                }
                long count = previous.count() + 1;
                buckets.set(bounds.length, count);
                next = new TimerSnapshot(count, previous.totalNanos() + nanos,
                        Math.max(previous.maxNanos(), nanos), buckets);
            } while (!state.compareAndSet(previous, next));
        }

        @Override
        public TimerSnapshot snapshot() {
            return state.get();
        }
    }
}
