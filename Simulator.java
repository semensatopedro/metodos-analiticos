import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.util.*;

/**
 * Multi-queue Kendall G/G/c/K simulator driven by a single provided sequence of random numbers.
 *
 * Properties:
 *  - Interarrival/service: t = min + U*(max-min) with a GLOBAL random stream (RND).
 *  - Time accounting is capped EXACTLY at the instant the LAST random is consumed.
 *  - Each queue supports c servers and system capacity K (includes those in service).
 *  - First arrival per queue via firstArrivalAt (nullable => no arrivals scheduled).
 */
public class Simulator {

    // ========================= Demo configuration =========================
    static final double[] RND = { 0.4, 0.2, 0.7, 0.5, 0.1, 0.8 };

    static final List<QueueDef> QUEUES = List.of(
            new QueueDef(
                    "FILA1",
                    2,              // servers (c)
                    5,              // capacity (K) = in service + waiting
                    2.0, 5.0,       // interarrival range
                    3.0, 5.0,       // service range
                    2.0             // first arrival time
            )
            // Add more queues if you want; they all share the same RND stream.
    );

    static final DecimalFormatSymbols BR = new DecimalFormatSymbols(new Locale("pt", "BR"));
    static final DecimalFormat DF4 = new DecimalFormat("0.0000", BR);
    static final DecimalFormat DF2P = new DecimalFormat("0.00'%'", BR);
    static String fmt4(double d) { return DF4.format(d); }

    public static void main(String[] args) {
        SimResult res = simulate(QUEUES, RND);

        System.out.println("====    REPORT   ======");

        for (QueueResult qr : res.queues) {
            System.out.println("* * * * * * ");
            System.out.println("Queue:   " + qr.def.name + " (G/G/" + qr.def.servers + "/" + qr.def.capacity + ")");
            System.out.println("Arrival: " + fmt4(qr.def.minArr) + " ... " + fmt4(qr.def.maxArr));
            System.out.println("Service: " + fmt4(qr.def.minSvc) + " ... " + fmt4(qr.def.maxSvc));
            System.out.println("* * * * * * ");
            System.out.printf("   %-18s %-18s %-12s%n", "State", "Time", "Probability");

            double T = res.horizon; // same cutoff horizon for all queues
            for (int s = 0; s < qr.stateTimes.length; s++) {
                double t = qr.stateTimes[s];
                double p = (T > 0) ? (t / T) : 0.0;
                System.out.printf("%7d %17s %18s%n", s, fmt4(t), DF2P.format(p * 100.0));
            }
            System.out.println();
            System.out.println("Number of losses: " + qr.losses);
            System.out.println();
        }

        System.out.println("= = = = = = = = = = ");
        System.out.println("Simulation average: " + fmt4(res.horizon));
    }

    static final class QueueDef {
        final String name;
        final int servers;
        final int capacity;
        final double minArr, maxArr;
        final double minSvc, maxSvc;
        final Double firstArrivalAt;

        QueueDef(String name, int servers, int capacity,
                 double minArr, double maxArr, double minSvc, double maxSvc,
                 Double firstArrivalAt) {
            this.name = name;
            this.servers = servers;
            this.capacity = capacity;
            this.minArr = minArr;
            this.maxArr = maxArr;
            this.minSvc = minSvc;
            this.maxSvc = maxSvc;
            this.firstArrivalAt = firstArrivalAt;
        }
    }

    static final class QueueRuntime {
        final QueueDef def;
        int inSystem = 0;
        int inService = 0;

        double nextArrival;
        // Keep all ongoing service completion times; earliest is at the head
        final PriorityQueue<Double> serviceEnds = new PriorityQueue<>();

        final double[] stateTimes;
        int losses = 0;

        QueueRuntime(QueueDef def) {
            this.def = def;
            this.stateTimes = new double[Math.max(0, def.capacity) + 1];
            this.nextArrival = (def.firstArrivalAt == null) ? Double.POSITIVE_INFINITY : def.firstArrivalAt;
        }

        double nextDeparture() {
            return serviceEnds.isEmpty() ? Double.POSITIVE_INFINITY : serviceEnds.peek();
        }

        void addServiceEnd(double when) {
            serviceEnds.add(when);
            inService++;
        }

        void completeOneService() {
            if (serviceEnds.isEmpty()) throw new IllegalStateException("No service to complete");
            serviceEnds.poll();
            inService--;
        }
    }

    static final class QueueResult {
        final QueueDef def;
        final double[] stateTimes;
        final int losses;
        QueueResult(QueueDef def, double[] stateTimes, int losses) {
            this.def = def; this.stateTimes = stateTimes; this.losses = losses;
        }
    }

    static final class SimResult {
        final double horizon;
        final List<QueueResult> queues;
        SimResult(double horizon, List<QueueResult> queues) {
            this.horizon = horizon; this.queues = queues;
        }
    }

    static final class GlobalFeeder {
        private final double[] u;
        private int idx = 0;
        private Double cutoffTime = null;

        GlobalFeeder(double[] u) { this.u = (u == null) ? new double[0] : u; }

        private double draw(double now, double min, double max) {
            if (idx >= u.length) throw new NoSuchElementException("No randoms left");
            double z = u[idx++];
            if (z < 0) z = 0; else if (z > 1) z = 1;
            if (idx == u.length) cutoffTime = now;
            return min + z * (max - min);
        }

        Double tryInterarrival(double now, QueueDef def) {
            if (idx >= u.length) return null;
            return draw(now, def.minArr, def.maxArr);
        }

        Double tryService(double now, QueueDef def) {
            if (idx >= u.length) return null;
            return draw(now, def.minSvc, def.maxSvc);
        }

        Double getCutoffTime() { return cutoffTime; }
    }

    // ========================= Simulation core =========================
    static SimResult simulate(List<QueueDef> defs, double[] rnd) {
        for (QueueDef qd : defs) {
            if (qd.servers < 1) throw new IllegalArgumentException("servers must be >= 1 for " + qd.name);
            if (qd.capacity < 0) throw new IllegalArgumentException("capacity must be >= 0 for " + qd.name);
        }

        List<QueueRuntime> Q = new ArrayList<>();
        for (QueueDef d : defs) Q.add(new QueueRuntime(d));

        GlobalFeeder feeder = new GlobalFeeder(rnd);
        double now = 0.0;

        while (true) {
            // Find earliest event among all queues
            int qi = -1;
            double tEvent = Double.POSITIVE_INFINITY;
            boolean isArrival = true;

            for (int i = 0; i < Q.size(); i++) {
                QueueRuntime r = Q.get(i);
                if (r.nextArrival < tEvent) { tEvent = r.nextArrival; qi = i; isArrival = true; }
                double nd = r.nextDeparture();
                if (nd < tEvent) { tEvent = nd; qi = i; isArrival = false; }
            }

            if (Double.isInfinite(tEvent)) break;

            // Cutoff guard: cap accounting at the instant of last draw
            Double cutoff = feeder.getCutoffTime();
            if (cutoff != null && tEvent > cutoff) {
                double dt = cutoff - now;
                if (dt > 0) {
                    for (QueueRuntime r : Q) r.stateTimes[r.inSystem] += dt;
                    now = cutoff;
                }
                break; // stop exactly at cutoff
            }

            // Advance time and accumulate state times
            double dt = tEvent - now;
            if (dt < -1e-12) throw new IllegalStateException("Time went backwards");
            if (dt > 0) {
                for (QueueRuntime r : Q) r.stateTimes[r.inSystem] += dt;
                now = tEvent;
            }

            QueueRuntime r = Q.get(qi);

            if (isArrival) {
                // ARRIVAL at qi
                if (r.inSystem >= r.def.capacity) {
                    r.losses++;
                } else {
                    r.inSystem++;
                    // if a server is free, try to start service immediately
                    if (r.inService < r.def.servers) {
                        Double svc = feeder.tryService(now, r.def);
                        if (svc != null) {
                            r.addServiceEnd(now + svc);
                        }
                        // if svc == null: cannot start service (no random left). We'll cap at cutoff anyway.
                    }
                }
                // schedule next arrival for this queue
                Double ia = feeder.tryInterarrival(now, r.def);
                r.nextArrival = (ia == null) ? Double.POSITIVE_INFINITY : now + ia;

            } else {
                // DEPARTURE at qi
                r.completeOneService();
                r.inSystem--;
                // If there are waiting customers and a free server, start as many as possible (up to server limit)
                while (r.inService < r.def.servers && r.inSystem > r.inService) {
                    Double svc = feeder.tryService(now, r.def);
                    if (svc == null) break; // can't start further services
                    r.addServiceEnd(now + svc);
                }
            }
        }

        double horizon = (feeder.getCutoffTime() != null) ? feeder.getCutoffTime() : now;

        List<QueueResult> out = new ArrayList<>();
        for (QueueRuntime r : Q) out.add(new QueueResult(r.def, r.stateTimes, r.losses));
        return new SimResult(horizon, out);
    }
}
