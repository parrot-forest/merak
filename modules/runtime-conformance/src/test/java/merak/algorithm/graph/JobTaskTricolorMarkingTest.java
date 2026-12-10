package merak.algorithm.graph;

import merak.annotation.AnnotationProcesser;
import merak.core.job.JobInfo;
import merak.ExtensionRegistry;
import merak.core.task.TaskNode;
import merak.api.MerakStrategyTask;
import merak.core.task.systemtask.EndTask;
import merak.core.task.systemtask.StartTask;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import io.vavr.Tuple2;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Assertions;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class JobTaskTricolorMarkingTest {

    /*
     * [0:s] -> [1] -> [5] \
     *                     -> [9] -> [11] --
     *      -> [2] -> [6] /                 \
     *      -> [3] -> [7] \                  --> [13] -> [-1:e]
     *                     -> [10]-> [12] --/     ^
     *      -> [4] -> [8] /                       |
     *      -> [14] ------------------------------
     */
    @Test
    public void checkCircle() {
        String jobName = "checkCircleTest";
        var registry = new ExtensionRegistry().discoverTasks("merak");

        // create job
        JobInfo jobInfo = JobInfo.builder().jobName(jobName).build();

        // create task pipline start
        final TaskNode startTask = SerialPipelineTaskNode.create();
        startTask.addTask(registry.newTask(StartTask.TASK_TYPE, jobName).get()).get();
        int[] startOut = {1, 2, 3, 4, 14};
        startTask.setStart().getOutEdgeIndexes(startOut);
        jobInfo.addTaskNode(startTask);

        // create task pipline 1
        final TaskNode pipeline1 = SerialPipelineTaskNode.create();
        pipeline1.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline1.setTaskNodeIndex(1);
        int[] in1 = {TaskNode.START_TASK_ID};
        pipeline1.setInEdgeIndexes(in1);
        int[] out1 = {5};
        pipeline1.getOutEdgeIndexes(out1);
        jobInfo.addTaskNode(pipeline1);

        // create task pipline 2
        final TaskNode pipeline2 = SerialPipelineTaskNode.create();
        pipeline2.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline2.setTaskNodeIndex(2);
        int[] in2 = {TaskNode.START_TASK_ID};
        pipeline2.setInEdgeIndexes(in2);
        int[] out2 = {6};
        pipeline2.getOutEdgeIndexes(out2);
        jobInfo.addTaskNode(pipeline2);

        // create task pipline 3
        final TaskNode pipeline3 = SerialPipelineTaskNode.create();
        pipeline3.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline3.setTaskNodeIndex(3);
        int[] in3 = {TaskNode.START_TASK_ID};
        pipeline3.setInEdgeIndexes(in3);
        int[] out3 = {7};
        pipeline3.getOutEdgeIndexes(out3);
        jobInfo.addTaskNode(pipeline3);

        // create task pipline 4
        final TaskNode pipeline4 = SerialPipelineTaskNode.create();
        pipeline4.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline4.setTaskNodeIndex(4);
        int[] in4 = {TaskNode.START_TASK_ID};
        pipeline4.setInEdgeIndexes(in4);
        int[] out4 = {8};
        pipeline4.getOutEdgeIndexes(out4);
        jobInfo.addTaskNode(pipeline4);

        // create task pipline 14
        final TaskNode pipeline14 = SerialPipelineTaskNode.create();
        pipeline14.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline14.setTaskNodeIndex(14);
        int[] in14 = {TaskNode.START_TASK_ID};
        pipeline14.setInEdgeIndexes(in14);
        int[] out14 = {13};
        pipeline14.getOutEdgeIndexes(out14);
        jobInfo.addTaskNode(pipeline14);

        // create task pipline 5
        final TaskNode pipeline5 = SerialPipelineTaskNode.create();
        pipeline5.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline5.setTaskNodeIndex(5);
        int[] in5 = {1};
        pipeline5.setInEdgeIndexes(in5);
        int[] out5 = {9};
        pipeline5.getOutEdgeIndexes(out5);
        jobInfo.addTaskNode(pipeline5);

        // create task pipline 6
        final TaskNode pipeline6 = SerialPipelineTaskNode.create();
        pipeline6.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline6.setTaskNodeIndex(6);
        int[] in6 = {2};
        pipeline6.setInEdgeIndexes(in6);
        int[] out6 = {9};
        pipeline6.getOutEdgeIndexes(out6);
        jobInfo.addTaskNode(pipeline6);

        // create task pipline 7
        final TaskNode pipeline7 = SerialPipelineTaskNode.create();
        pipeline7.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline7.setTaskNodeIndex(7);
        int[] in7 = {3};
        pipeline7.setInEdgeIndexes(in7);
        int[] out7 = {10};
        pipeline7.getOutEdgeIndexes(out7);
        jobInfo.addTaskNode(pipeline7);

        // create task pipline 8
        final TaskNode pipeline8 = SerialPipelineTaskNode.create();
        pipeline8.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline8.setTaskNodeIndex(8);
        int[] in8 = {4};
        pipeline8.setInEdgeIndexes(in8);
        int[] out8 = {10};
        pipeline8.getOutEdgeIndexes(out8);
        jobInfo.addTaskNode(pipeline8);

        // create task pipline 9
        final TaskNode pipeline9 = SerialPipelineTaskNode.create();
        pipeline9.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline9.setTaskNodeIndex(9);
        int[] in9 = {5, 6};
        pipeline9.setInEdgeIndexes(in9);
        int[] out9 = {11};
        pipeline9.getOutEdgeIndexes(out9);
        jobInfo.addTaskNode(pipeline9);

        // create task pipline 10
        final TaskNode pipeline10 = SerialPipelineTaskNode.create();
        pipeline10.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline10.setTaskNodeIndex(10);
        int[] in10 = {7, 8};
        pipeline10.setInEdgeIndexes(in10);
        int[] out10 = {12};
        pipeline10.getOutEdgeIndexes(out10);
        jobInfo.addTaskNode(pipeline10);

        // create task pipline 11
        final TaskNode pipeline11 = SerialPipelineTaskNode.create();
        pipeline11.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline11.setTaskNodeIndex(11);
        int[] in11 = {9};
        pipeline11.setInEdgeIndexes(in11);
        int[] out11 = {13};
        pipeline11.getOutEdgeIndexes(out11);
        jobInfo.addTaskNode(pipeline11);

        // create task pipline 12
        final TaskNode pipeline12 = SerialPipelineTaskNode.create();
        pipeline12.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline12.setTaskNodeIndex(12);
        int[] in12 = {10};
        pipeline12.setInEdgeIndexes(in12);
        int[] out12 = {13};
        pipeline12.getOutEdgeIndexes(out12);
        jobInfo.addTaskNode(pipeline12);

        // create task pipline 13
        final TaskNode pipeline13 = SerialPipelineTaskNode.create();
        pipeline13.addTask(
                ((MerakStrategyTask) registry.newTask(MerakStrategyTask.TASK_TYPE, jobName).get())
                        .setStrategyName("test_task"));
        pipeline13.setTaskNodeIndex(13);
        int[] in13 = {11, 12};
        pipeline13.setInEdgeIndexes(in13);
        int[] out13 = {TaskNode.END_TASK_ID};
        pipeline13.getOutEdgeIndexes(out13);
        jobInfo.addTaskNode(pipeline13);

        // create task pipline end
        final TaskNode endTask = SerialPipelineTaskNode.create();
        endTask.addTask(registry.newTask(EndTask.TASK_TYPE, jobName).get()).get();
        int[] endIn = {13};
        endTask.setEnd().setInEdgeIndexes(endIn);
        jobInfo.addTaskNode(endTask);

        // no circle
        assertTrue(JobTaskTricolorMarking.findCircle(jobInfo).isEmpty());

        // change to have circle
        /*
         * [0:s] -> [1] -> [5] \
         *                     -> [9] -> [11] ----
         *                        ^              |
         *      -> [2] -> [6] ----               |
         *                 |                     |
         *                 v                     |
         *      -> [3] -> [7] \ <----------|     ---> [13] -> [-1:e]
         *                     \           |          ^
         *                     -> [10]-> [12]         |
         *      -> [4] -> [8] /                       |
         *      -> [14] ------------------------------
         */
        out12 = new int[] {7};
        pipeline12.getOutEdgeIndexes(out12);
        out6 = new int[] {7, 9};
        pipeline6.getOutEdgeIndexes(out6);
        jobInfo.resetMarkColorWhite();
        // have circle
        List<Tuple2<Integer, Integer>> circle =
                JobTaskTricolorMarking.findCircle(jobInfo).getOrElse(Assertions::fail);
        assertEquals(circle.size(), 1);
        assertEquals(circle.get(0), new Tuple2<>(12, 7));
    }
}
