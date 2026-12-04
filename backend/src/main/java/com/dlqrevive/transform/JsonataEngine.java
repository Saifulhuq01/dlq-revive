package com.dlqrevive.transform;

import com.api.jsonata4java.expressions.Expressions;
import com.api.jsonata4java.expressions.EvaluateException;
import com.api.jsonata4java.expressions.ParseException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * JsonataEngine — Safe, declarative JSON-to-JSON transformation.
 *
 * SECURITY RULE: JSONata ONLY. NEVER Groovy. NEVER JavaScript eval().
 * JSONata has no system, file or network access, so user expressions cannot reach the host.
 * It IS Turing-complete (recursive functions), so every evaluation is bounded by a timeout
 * and a maximum call depth to stop runaway expressions from exhausting CPU or the stack.
 */
@Service
public class JsonataEngine {

    private static final Logger log = LoggerFactory.getLogger(JsonataEngine.class);
    /** Max wall-clock time for one evaluation. */
    static final long TIMEOUT_MS = 2_000;
    /** Max function-call depth for one evaluation. */
    static final int MAX_DEPTH = 200;

    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Transforms a JSON string using a JSONata expression.
     *
     * @param jsonInput  The input JSON string (DLQ message value)
     * @param expression The JSONata expression to apply
     * @return The transformed JSON string
     * @throws TransformationException if the expression is invalid or transformation fails
     */
    public String transform(String jsonInput, String expression) {
        try {
            JsonNode inputData = objectMapper.readTree(jsonInput);

            Expressions expr = Expressions.parse(expression);
            // Bounded evaluation: JSONata supports recursive functions, so an expression like
            // ($f := function($n){ $f($n+1) }; $f(0)) would otherwise run until StackOverflowError.
            JsonNode result = expr.evaluate(inputData, TIMEOUT_MS, MAX_DEPTH);

            if (result == null || result.isNull()) {
                throw new TransformationException("JSONata expression returned null. " +
                        "Check that the expression matches the input structure.");
            }

            String output = objectMapper.writeValueAsString(result);
            log.debug("Transformation successful: {} chars → {} chars", jsonInput.length(), output.length());
            return output;

        } catch (TransformationException e) {
            throw e;
        } catch (StackOverflowError e) {
            // Safety net in case the depth limit is not reached first (very deep JSON input, etc.)
            log.warn("JSONata evaluation overflowed the stack");
            throw new TransformationException("Expression recursed too deeply (max depth " + MAX_DEPTH + ")");
        } catch (Exception e) {
            log.error("JSONata transformation failed: {}", e.getMessage());
            throw new TransformationException("Transformation failed: " + e.getMessage(), e);
        }
    }

    /**
     * Evaluates a JSONata predicate (e.g. {@code error.code = "SCHEMA_MISMATCH"}) with JSONata's
     * {@code $boolean} truthiness. A message that is not JSON never matches.
     *
     * @throws TransformationException if the predicate is invalid or exceeds the evaluation limits
     */
    public boolean matches(String jsonInput, String predicate) {
        JsonNode input;
        try {
            input = objectMapper.readTree(jsonInput);
        } catch (Exception e) {
            return false;
        }
        try {
            JsonNode result = Expressions.parse("$boolean((\n" + predicate + "\n))")
                    .evaluate(input, TIMEOUT_MS, MAX_DEPTH);
            return result != null && result.asBoolean(false);
        } catch (StackOverflowError e) {
            throw new TransformationException("Filter recursed too deeply (max depth " + MAX_DEPTH + ")");
        } catch (Exception e) {
            throw new TransformationException("Filter failed: " + e.getMessage(), e);
        }
    }

    /**
     * Validates a JSONata expression without executing it against data.
     *
     * @param expression The JSONata expression to validate
     * @return true if the expression is syntactically valid
     */
    public boolean validate(String expression) {
        try {
            Expressions.parse(expression);
            return true;
        } catch (Exception e) {
            log.debug("Invalid JSONata expression: {}", e.getMessage());
            return false;
        }
    }
}
