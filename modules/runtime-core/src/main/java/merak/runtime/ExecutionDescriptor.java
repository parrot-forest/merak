package merak.runtime;

import merak.api.Values;
import merak.runtime.spi.CellCapability;

import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/** 一次运行固定的纯数据执行合同；持久化时不携带线程、Actor地址或业务闭包。 */
public record ExecutionDescriptor(
        int semanticsVersion,
        BackendId backend,
        String defaultExecutionProfile,
        Map<String, ProfileRequirement> executionProfiles,
        Set<CellCapability> requiredCapabilities,
        SelectionReason selectionReason,
        String selectionPolicyVersion) {
    public enum SelectionReason {
        ENGINE_DEFAULT,
        EXPLICIT_SUBMISSION,
        RECOVERY_DEFAULT,
        RECOVERY_EXPLICIT,
        AUTOMATIC_DEFAULT,
        RECOVERY_AUTOMATIC_DEFAULT;

        String policyVersion() {
            return this == AUTOMATIC_DEFAULT || this == RECOVERY_AUTOMATIC_DEFAULT
                    ? "conservative-auto-1"
                    : "fixed-1";
        }
    }

    public record ProfileRequirement(int version, ExecutionMode mode) {
        public ProfileRequirement {
            if (version < 1)
                throw new IllegalArgumentException("Invalid execution profile version");
            Objects.requireNonNull(mode, "mode");
        }
    }

    public ExecutionDescriptor {
        if (semanticsVersion != 1)
            throw new IllegalArgumentException("Unsupported runtime semantics version");
        Objects.requireNonNull(backend, "backend");
        ExecutionProfile.validateId(defaultExecutionProfile);
        var profiles = new TreeMap<String, ProfileRequirement>();
        Objects.requireNonNull(executionProfiles, "executionProfiles")
                .forEach(
                        (id, requirement) -> {
                            ExecutionProfile.validateId(id);
                            profiles.put(
                                    id, Objects.requireNonNull(requirement, "profileRequirement"));
                        });
        if (!profiles.containsKey(defaultExecutionProfile)) {
            throw new IllegalArgumentException("Default execution profile is not described");
        }
        executionProfiles = Collections.unmodifiableMap(profiles);
        requiredCapabilities =
                Set.copyOf(Objects.requireNonNull(requiredCapabilities, "requiredCapabilities"));
        if (!requiredCapabilities.equals(EnumSet.allOf(CellCapability.class))) {
            throw new IllegalArgumentException(
                    "Runtime semantics require the complete control capability set");
        }
        Objects.requireNonNull(selectionReason, "selectionReason");
        if (!selectionReason.policyVersion().equals(selectionPolicyVersion)) {
            throw new IllegalArgumentException("Unsupported selection policy version");
        }
    }

    public static ExecutionDescriptor selected(
            BackendId backend,
            String defaultProfile,
            Map<String, ExecutionProfile> catalog,
            SelectionReason reason) {
        var profiles = new TreeMap<String, ProfileRequirement>();
        catalog.forEach(
                (id, profile) -> {
                    if (!id.equals(profile.id()))
                        throw new IllegalArgumentException("Execution profile identity mismatch");
                    profiles.put(id, new ProfileRequirement(profile.version(), profile.mode()));
                });
        return new ExecutionDescriptor(
                1,
                backend,
                defaultProfile,
                profiles,
                EnumSet.allOf(CellCapability.class),
                reason,
                reason.policyVersion());
    }

    /** 后端可以受控接管；原运行的默认配置、版本和能力要求必须保留。资源并发上限由目标宿主配置。 */
    public void requireCompatibleResources(ExecutionDescriptor target) {
        Objects.requireNonNull(target, "target");
        if (semanticsVersion != target.semanticsVersion
                || !defaultExecutionProfile.equals(target.defaultExecutionProfile)
                || !target.requiredCapabilities.containsAll(requiredCapabilities)
                || !target.executionProfiles.entrySet().containsAll(executionProfiles.entrySet())) {
            throw new IllegalArgumentException(
                    "Recovery target does not satisfy the stored execution contract");
        }
    }

    public Values toValues() {
        var profiles = new LinkedHashMap<String, Object>();
        executionProfiles.forEach(
                (id, requirement) ->
                        profiles.put(
                                id,
                                Map.of(
                                        "version",
                                        requirement.version(),
                                        "mode",
                                        requirement.mode().name())));
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        2,
                        "semanticsVersion",
                        semanticsVersion,
                        "backend",
                        backend.name(),
                        "defaultExecutionProfile",
                        defaultExecutionProfile,
                        "executionProfiles",
                        profiles,
                        "requiredCapabilities",
                        requiredCapabilities.stream().map(Enum::name).sorted().toList(),
                        "selectionReason",
                        selectionReason.name(),
                        "selectionPolicyVersion",
                        selectionPolicyVersion));
    }

    public static ExecutionDescriptor fromValues(Values data) {
        if (!data.asMap()
                        .keySet()
                        .equals(
                                Set.of(
                                        "formatVersion",
                                        "semanticsVersion",
                                        "backend",
                                        "defaultExecutionProfile",
                                        "executionProfiles",
                                        "requiredCapabilities",
                                        "selectionReason",
                                        "selectionPolicyVersion"))
                || data.require("formatVersion", Integer.class) != 2) {
            throw new IllegalArgumentException("Unsupported execution descriptor format");
        }
        var profiles = new TreeMap<String, ProfileRequirement>();
        var rawProfiles = data.require("executionProfiles", Map.class);
        for (var entry : rawProfiles.entrySet()) {
            var row = (Map.Entry<?, ?>) entry;
            var profile = object(row.getValue());
            if (!profile.asMap().keySet().equals(Set.of("version", "mode"))) {
                throw new IllegalArgumentException("Invalid execution profile requirement");
            }
            profiles.put(
                    (String) row.getKey(),
                    new ProfileRequirement(
                            profile.require("version", Integer.class),
                            ExecutionMode.valueOf(profile.require("mode", String.class))));
        }
        var capabilities = EnumSet.noneOf(CellCapability.class);
        for (var raw : data.require("requiredCapabilities", List.class)) {
            if (!capabilities.add(CellCapability.valueOf((String) raw))) {
                throw new IllegalArgumentException("Duplicate execution capability");
            }
        }
        return new ExecutionDescriptor(
                data.require("semanticsVersion", Integer.class),
                BackendId.valueOf(data.require("backend", String.class)),
                data.require("defaultExecutionProfile", String.class),
                profiles,
                capabilities,
                SelectionReason.valueOf(data.require("selectionReason", String.class)),
                data.require("selectionPolicyVersion", String.class));
    }

    private static Values object(Object value) {
        if (!(value instanceof Map<?, ?> map))
            throw new IllegalArgumentException("Expected an execution object");
        var data = new LinkedHashMap<String, Object>();
        for (var entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key))
                throw new IllegalArgumentException("Invalid execution key");
            data.put(key, entry.getValue());
        }
        return Values.copyOf(data);
    }
}
