package org.mifos.connector.common.worker;

import java.util.Map;

/** One workflow step: variables in, variables out. Throws to report a problem. */
@FunctionalInterface
public interface Step {

    Map<String, Object> run(Map<String, Object> variables) throws Exception;
}
