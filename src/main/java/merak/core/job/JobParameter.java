package merak.core.job;

import merak.core.base.ValueMap;

public class JobParameter extends ValueMap {
    public JobParameter freeze() {
        freezeValues();
        return this;
    }
}
