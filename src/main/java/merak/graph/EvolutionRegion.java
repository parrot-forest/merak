package merak.graph;

import java.time.Duration;
import java.util.*;

/** An entry barrier declared before a scope starts. Its controller may claim it once execution begins. */
public record EvolutionRegion(String name, String controller, Set<String> members, Duration ttl) {
    public EvolutionRegion {
        identifier(name);
        identifier(controller);
        Objects.requireNonNull(members);
        Objects.requireNonNull(ttl);
        if (members.isEmpty()
                || members.size() > 10_000
                || ttl.isZero()
                || ttl.isNegative()
                || ttl.compareTo(Duration.ofHours(1)) > 0)
            throw new IllegalArgumentException("Invalid evolution region");
        var ordered = new TreeSet<String>();
        members.forEach(
                id -> {
                    identifier(id);
                    if (id.equals(controller))
                        throw new IllegalArgumentException("Region cannot hold its controller");
                    ordered.add(id);
                });
        members = Collections.unmodifiableSet(new LinkedHashSet<>(ordered));
    }

    private static void identifier(String id) {
        if (id == null || id.length() > 256 || !id.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid region identifier");
    }

    Map<String, Object> planData() {
        var row = new LinkedHashMap<String, Object>();
        row.put("name", name);
        row.put("controller", controller);
        row.put("members", List.copyOf(members));
        row.put("ttlNanos", ttl.toNanos());
        return row;
    }
}
