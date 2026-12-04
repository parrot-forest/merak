package merak;

import merak.api.MerakJobResult;
import merak.api.MerakValue;
import io.vavr.control.Option;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

public class MerakJobResultTest {

    @Test
    public void isSucceed() {
        MerakJobResult result = new MerakJobResult.JobSucceed<>();
        assertTrue(result.isSucceed());
        assertFalse(result.isFailed());
        MerakValue value = new MerakValue();
        value.setInteger(23);
        result = new MerakJobResult.JobSucceed<>(value);
        assertEquals(23, ((MerakValue) result.getResultData().get()).getInteger().get());
        value.setString("abcd");
        result = new MerakJobResult.JobSucceed<>(value);
        assertEquals("abcd", ((MerakValue) result.getResultData().get()).getString().get());
        assertTrue(MerakJobResult.succeed().isSucceed());
        assertEquals(MerakJobResult.succeed().getResultData(), Option.none());
    }

    @Test
    public void isFailed() {
        MerakJobResult.JobFailed<?> result = new MerakJobResult.JobFailed<>();
        assertTrue(result.isFailed());
        assertFalse(result.isSucceed());
        assertEquals(result.getException(), Option.none());
        Exception exception = new Exception("abcd");
        result = new MerakJobResult.JobFailed<>(exception);
        assertSame(exception, result.getResultData().get());
        assertInstanceOf(Exception.class, result.getException().get());
        assertEquals(result.getResultData().get(), exception);
        assertEquals(MerakJobResult.failed(exception).getException().get(), exception);
    }

    @Test
    public void getResultData() {
        var value = MerakJobResult.succeed();
        assertTrue(value.getResultData().isEmpty());
        value.setObject(List.of(1, 2, 3, 4));
        assertEquals(List.of(1, 2, 3, 4), value.getResultData().get());
        value.setString("named", "independent");
        assertEquals("independent", value.getResultData("named").get());
        assertEquals(List.of(1, 2, 3, 4), value.getResultData().get());
    }
}
