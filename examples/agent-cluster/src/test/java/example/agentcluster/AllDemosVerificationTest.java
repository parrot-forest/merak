package example.agentcluster;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
class AllDemosVerificationTest {

  @Test
  void demo1DurableNamedSessionsAndResume() throws Exception {
    DurableNamedSessionDemo.run();
  }

  @Test
  void demo2DynamicMultiAgentTeams() throws Exception {
    DynamicTeamDemo.run();
  }

  @Test
  void demo3AgentKitAndMcp() throws Exception {
    AgentKitAndMcpDemo.run();
  }

  @Test
  void demo4RemoteAndClusterDeployment() throws Exception {
    ClusterDeploymentDemo.run();
  }

  @Test
  void demo5SchemeAndCrossComponentEcosystemInterop() throws Exception {
    SchemeEcosystemInteropDemo.run();
  }

  @Test
  void demo6JavaHostFullCrossComponentEcosystemInterop() throws Exception {
    JavaHostEcosystemInteropDemo.run();
  }
}
