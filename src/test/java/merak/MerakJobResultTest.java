package merak;

import com.google.common.collect.Lists;
import merak.api.MerakJobResult;
import merak.api.MerakValue;
import io.vavr.control.Option;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

public class MerakJobResultTest {

    @Mock
    MerakJobResult jobResult;

    @BeforeEach
    public void setUp() {
        jobResult = Mockito.mock(MerakJobResult.class);
    }

    @AfterEach
    public void after() {
    }

    @Test
    public void isSucceed() {
        MerakJobResult result = new MerakJobResult.JobSucceed<>();
        assertTrue(result.isSucceed());
        assertFalse(result.isFailed());
        MerakValue value = new MerakValue();
        value.setInteger(23);
        result = new MerakJobResult.JobSucceed<>(value);
        result.getResultData().peek(r -> assertEquals(((MerakValue)r).getInteger().get(), 23));
        value.setString("abcd");
        result = new MerakJobResult.JobSucceed<>(value);
        result.getResultData().peek(r -> assertEquals(((MerakValue)r).getString().get(), "abcd"));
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
        result.getResultData().peek(r -> assertInstanceOf(Exception.class, r));
        assertInstanceOf(Exception.class, result.getException().get());
        assertEquals(result.getResultData().get(), exception);
        assertEquals(MerakJobResult.failed(exception).getException().get(), exception);
    }

    @Test
    public void getResultData() {
        // mock: resultData == null
        assertNull(jobResult.getResultData());
        Mockito.when(jobResult.getResultData())
                .thenReturn(Option.of(Lists.newArrayList(1,2,3,4)));
        assertTrue(jobResult.getResultData().isDefined());
        List<Integer> result = (List<Integer>)jobResult.getResultData().get();
        assertArrayEquals(result.toArray(),
                Lists.newArrayList(1,2,3,4).toArray());
    }
}
