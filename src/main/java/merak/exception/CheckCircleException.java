package merak.exception;

import io.vavr.Tuple2;

import java.util.List;
import java.util.stream.Collectors;

public class CheckCircleException extends CheckException {
    private static final String error = "there are some circle: ";

    public CheckCircleException(List<Tuple2<Integer, Integer>> circle) {
        super(
                error
                        + circle.stream()
                                .map(tuple -> "(" + tuple._1 + "->" + tuple._2 + ")")
                                .collect(Collectors.joining(" ")));
    }
}
