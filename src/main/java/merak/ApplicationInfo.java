package merak;

/** 兼容应用标记容器，无隐式应用发现或服务注册行为。 */
public class ApplicationInfo {

    public static ApplicationInfo create() {
        return new ApplicationInfo();
    }
}
