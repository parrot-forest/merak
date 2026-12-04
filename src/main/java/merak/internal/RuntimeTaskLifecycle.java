package merak.internal;

import merak.api.MerakTaskContext;
import merak.api.Task;

/** 兼容Task发送钩子仅在body/post成功后运行；执行占用在所有收尾路径释放。 */
interface RuntimeTaskLifecycle extends Task {
    void afterTask(MerakTaskContext context, boolean succeeded) throws Exception;
}
