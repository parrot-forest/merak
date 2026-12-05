package merak.base;

import merak.core.job.JobInfo;
import merak.core.task.TaskFactory;
import merak.core.task.TaskNode;
import merak.core.task.strategy.StrategyTask;
import merak.core.task.tasknode.SerialPipelineTaskNode;

import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class TestTaskPipelines {

    /*
     *       |-> [1]  \
     *       |-> [2]   \
     * [0:start]        |-> [5] -> [6] -> [7] -> [8] ->[9] -> [-1:end]
     *       |-> [3]   /
     *       |-> [4] /
     */
    // taskpipeline total: 11
    public static void createTaskPipelines_1(
            String jobName,
            JobInfo jobInfo,
            String startTaskType,
            String taskType,
            String endTaskType) {
        // create task pipline start
        final TaskNode startTask = SerialPipelineTaskNode.create();
        startTask.addTask(TaskFactory.newTask(startTaskType, jobName).get()).get();
        int[] startOut = {1, 2, 3, 4};
        startTask.setStart().getOutEdgeIndexes(startOut);
        assertEquals(startTask.taskCount(), 1);
        assertEquals(startTask.getOutEdgeIndexes(), startOut);
        jobInfo.addTaskNode(startTask)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 1
        final TaskNode pipeline1 = SerialPipelineTaskNode.create();
        IntStream.range(0, 11)
                .forEach(
                        x ->
                                pipeline1
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline1.taskCount(), 11);
        pipeline1.setTaskNodeIndex(1);
        int[] in1 = {TaskNode.START_TASK_ID};
        pipeline1.setInEdgeIndexes(in1);
        int[] out1 = {5};
        pipeline1.getOutEdgeIndexes(out1);
        assertEquals(pipeline1.getInEdgeIndexes(), in1);
        assertEquals(pipeline1.getOutEdgeIndexes(), out1);
        jobInfo.addTaskNode(pipeline1)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 2
        final TaskNode pipeline2 = SerialPipelineTaskNode.create();
        IntStream.range(0, 7)
                .forEach(
                        x ->
                                pipeline2
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline2.taskCount(), 7);
        pipeline2.setTaskNodeIndex(2);
        int[] in2 = {0};
        pipeline2.setInEdgeIndexes(in2);
        int[] out2 = {5};
        pipeline2.getOutEdgeIndexes(out2);
        jobInfo.addTaskNode(pipeline2)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });
        assertEquals(pipeline2.getInEdgeIndexes(), in2);
        assertEquals(pipeline2.getOutEdgeIndexes(), out2);
        assertEquals(jobInfo.taskNodeSize(), 3);

        // create task pipline 3
        final TaskNode pipeline3 = SerialPipelineTaskNode.create();
        IntStream.range(0, 5)
                .forEach(
                        x ->
                                pipeline3
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline3.taskCount(), 5);
        pipeline3.setTaskNodeIndex(3);
        int[] in3 = {0};
        pipeline3.setInEdgeIndexes(in3);
        int[] out3 = {5};
        pipeline3.getOutEdgeIndexes(out3);
        jobInfo.addTaskNode(pipeline3)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 4
        final TaskNode pipeline4 = SerialPipelineTaskNode.create();
        IntStream.range(0, 8)
                .forEach(
                        x ->
                                pipeline4
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline4.taskCount(), 8);
        pipeline4.setTaskNodeIndex(4);
        int[] in4 = {0};
        pipeline4.setInEdgeIndexes(in4);
        int[] out4 = {5};
        pipeline4.getOutEdgeIndexes(out4);
        jobInfo.addTaskNode(pipeline4)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 5
        final TaskNode pipeline5 = SerialPipelineTaskNode.create();
        IntStream.range(0, 1)
                .forEach(
                        x ->
                                pipeline5
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline5.taskCount(), 1);
        pipeline5.setTaskNodeIndex(5);
        int[] in5 = {1, 2, 3, 4};
        pipeline5.setInEdgeIndexes(in5);
        int[] out5 = {6};
        pipeline5.getOutEdgeIndexes(out5);
        jobInfo.addTaskNode(pipeline5)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 6
        final TaskNode pipeline6 = SerialPipelineTaskNode.create();
        IntStream.range(0, 2)
                .forEach(
                        x ->
                                pipeline6
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline6.taskCount(), 2);
        pipeline6.setTaskNodeIndex(6);
        int[] in6 = {5};
        pipeline6.setInEdgeIndexes(in6);
        int[] out6 = {7};
        pipeline6.getOutEdgeIndexes(out6);
        jobInfo.addTaskNode(pipeline6)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 7
        final TaskNode pipeline7 = SerialPipelineTaskNode.create();
        IntStream.range(0, 2)
                .forEach(
                        x ->
                                pipeline7
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline7.taskCount(), 2);
        pipeline7.setTaskNodeIndex(7);
        int[] in7 = {6};
        pipeline7.setInEdgeIndexes(in7);
        int[] out7 = {8};
        pipeline7.getOutEdgeIndexes(out7);
        jobInfo.addTaskNode(pipeline7)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 8
        final TaskNode pipeline8 = SerialPipelineTaskNode.create();
        IntStream.range(0, 2)
                .forEach(
                        x ->
                                pipeline8
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline8.taskCount(), 2);
        pipeline8.setTaskNodeIndex(8);
        int[] in8 = {7};
        pipeline8.setInEdgeIndexes(in8);
        int[] out8 = {9};
        pipeline8.getOutEdgeIndexes(out8);
        jobInfo.addTaskNode(pipeline8)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline 9
        final TaskNode pipeline9 = SerialPipelineTaskNode.create();
        IntStream.range(0, 2)
                .forEach(
                        x ->
                                pipeline9
                                        .addTask(
                                                ((StrategyTask)
                                                                TaskFactory.newTask(
                                                                                taskType, jobName)
                                                                        .get())
                                                        .setStrategyName("test_task"))
                                        .get());
        assertEquals(pipeline9.taskCount(), 2);
        pipeline9.setTaskNodeIndex(9);
        int[] in9 = {8};
        pipeline9.setInEdgeIndexes(in9);
        int[] out9 = {TaskNode.END_TASK_ID};
        pipeline9.getOutEdgeIndexes(out9);
        jobInfo.addTaskNode(pipeline9)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        // create task pipline end
        final TaskNode endTask = SerialPipelineTaskNode.create();
        endTask.addTask(TaskFactory.newTask(endTaskType, jobName).get()).get();
        assertEquals(endTask.taskCount(), 1);
        int[] endIn = {9};
        endTask.setEnd().setInEdgeIndexes(endIn);
        assertEquals(endTask.getInEdgeIndexes(), endIn);
        jobInfo.addTaskNode(endTask)
                .getOrElseThrow(
                        e -> {
                            throw (RuntimeException) e;
                        });

        assertEquals(jobInfo.taskNodeSize(), 11);
    }
}
