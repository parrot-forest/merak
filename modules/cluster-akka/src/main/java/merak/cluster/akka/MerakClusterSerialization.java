package merak.cluster.akka;

/**
 * Marker interface bound to Akka Jackson JSON serialization ({@code jackson-json}). Java native
 * serialization is explicitly disabled ({@code akka.actor.allow-java-serialization = off}) so
 * credentials and host closures can never cross cluster boundaries.
 */
public interface MerakClusterSerialization {}
