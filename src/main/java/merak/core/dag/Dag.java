package merak.core.dag;

public class Dag {
    private final java.util.List<merak.core.task.TaskNode<?>> taskNodes =
            new java.util.ArrayList<>();
    private final java.util.Map<
                    merak.core.task.TaskNode<?>,
                    java.util.function.Supplier<? extends merak.core.task.TaskNode<?>>>
            runFactories = new java.util.IdentityHashMap<>();
    private final java.util.Map<merak.core.task.TaskNode<?>, StrategyNodeDeclaration> declarations =
            new java.util.IdentityHashMap<>();

    public Dag addTaskNode(merak.core.task.TaskNode<?> node) {
        taskNodes.add(java.util.Objects.requireNonNull(node, "node"));
        return this;
    }

    public java.util.List<merak.core.task.TaskNode<?>> getTaskNodes() {
        return java.util.List.copyOf(taskNodes);
    }

    public Dag addTaskNode(
            merak.core.task.TaskNode<?> definition,
            java.util.function.Supplier<? extends merak.core.task.TaskNode<?>> runFactory) {
        java.util.Objects.requireNonNull(definition, "definition");
        java.util.Objects.requireNonNull(runFactory, "runFactory");
        if (runFactories.putIfAbsent(definition, runFactory) != null)
            throw new IllegalArgumentException("Node factory already registered");
        return addTaskNode(definition);
    }

    public java.util.Optional<java.util.function.Supplier<? extends merak.core.task.TaskNode<?>>>
            runFactory(merak.core.task.TaskNode<?> definition) {
        return java.util.Optional.ofNullable(runFactories.get(definition));
    }

    public Dag declareNode(
            merak.core.task.TaskNode<?> definition, StrategyNodeDeclaration declaration) {
        java.util.Objects.requireNonNull(definition, "definition");
        java.util.Objects.requireNonNull(declaration, "declaration");
        if (taskNodes.stream().noneMatch(node -> node == definition))
            throw new IllegalArgumentException("Declaration requires a node in this Dag");
        if (declarations.putIfAbsent(definition, declaration) != null)
            throw new IllegalArgumentException("Node declaration already registered");
        return this;
    }

    public Dag addTaskNode(
            merak.core.task.TaskNode<?> definition,
            java.util.function.Supplier<? extends merak.core.task.TaskNode<?>> runFactory,
            StrategyNodeDeclaration declaration) {
        java.util.Objects.requireNonNull(declaration, "declaration");
        addTaskNode(definition, runFactory);
        return declareNode(definition, declaration);
    }

    public java.util.Optional<StrategyNodeDeclaration> declaration(
            merak.core.task.TaskNode<?> definition) {
        return java.util.Optional.ofNullable(declarations.get(definition));
    }

    public Dag addDeclaredTaskNode(
            merak.core.task.TaskNode<?> definition,
            StrategyNodeDeclaration declaration,
            java.util.function.Function<
                            StrategyNodeDeclaration, ? extends merak.core.task.TaskNode<?>>
                    runFactory) {
        java.util.Objects.requireNonNull(declaration, "declaration");
        java.util.Objects.requireNonNull(runFactory, "runFactory");
        return addTaskNode(definition, new DeclaredFactory(declaration, runFactory), declaration);
    }

    public boolean declarationBound(merak.core.task.TaskNode<?> definition) {
        return runFactories.get(definition) instanceof DeclaredFactory;
    }

    /** 接收快照复制同一工厂及声明，同时保留返回原型节点的拒绝检查。 */
    public void copyBindingsFrom(
            Dag source, merak.core.task.TaskNode<?> original, merak.core.task.TaskNode<?> copy) {
        java.util.Objects.requireNonNull(source, "source");
        if (source.taskNodes.stream().noneMatch(node -> node == original)
                || taskNodes.stream().noneMatch(node -> node == copy))
            throw new IllegalArgumentException("Cannot copy bindings of an unknown node");
        if (runFactories.containsKey(copy) || declarations.containsKey(copy))
            throw new IllegalArgumentException("Node bindings already copied");
        var factory = source.runFactories.get(original);
        if (factory != null) {
            java.util.function.Supplier<merak.core.task.TaskNode<?>> guarded =
                    () -> {
                        var runtime = factory.get();
                        if (runtime == original)
                            throw new IllegalArgumentException(
                                    "Node run factory returned its definition");
                        return runtime;
                    };
            if (factory instanceof DeclaredFactory declared)
                runFactories.put(
                        copy, new DeclaredFactory(declared.declaration, ignored -> guarded.get()));
            else runFactories.put(copy, guarded);
        }
        var declaration = source.declarations.get(original);
        if (declaration != null) declarations.put(copy, declaration);
    }

    private static final class DeclaredFactory
            implements java.util.function.Supplier<merak.core.task.TaskNode<?>> {
        private final StrategyNodeDeclaration declaration;
        private final java.util.function.Function<
                        StrategyNodeDeclaration, ? extends merak.core.task.TaskNode<?>>
                factory;

        DeclaredFactory(
                StrategyNodeDeclaration declaration,
                java.util.function.Function<
                                StrategyNodeDeclaration, ? extends merak.core.task.TaskNode<?>>
                        factory) {
            this.declaration = declaration;
            this.factory = factory;
        }

        @Override
        public merak.core.task.TaskNode<?> get() {
            return factory.apply(declaration);
        }
    }
}
