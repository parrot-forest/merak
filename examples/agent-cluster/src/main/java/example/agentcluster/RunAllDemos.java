package example.agentcluster;

/** Runs all 5 self-contained Merak Agent, Team, Cluster &amp; Scheme Ecosystem demos end-to-end. */
public final class RunAllDemos {

  public static void main(String[] args) throws Exception {
    System.out.println("========================================================================");
    System.out.println(" Merak Agent, Dynamic Team, Agent Kit, MCP, Cluster & Scheme Interop");
    System.out.println("========================================================================");

    DurableNamedSessionDemo.run();
    DynamicTeamDemo.run();
    AgentKitAndMcpDemo.run();
    ClusterDeploymentDemo.run();
    SchemeEcosystemInteropDemo.run();
    JavaHostEcosystemInteropDemo.run();

    System.out.println("\n========================================================================");
    System.out.println(" ALL 6 DEMOS PASSED SUCCESSFULLY!");
    System.out.println("========================================================================");
  }
}
