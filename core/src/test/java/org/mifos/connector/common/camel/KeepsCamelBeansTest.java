package org.mifos.connector.common.camel;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.mifos.connector.common.interceptor.annotation.EnableJsonWebSignature;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

/** A connector that uses Camel relies on these beans: the Camel condition must not hide them from it. */
class KeepsCamelBeansTest {

    @Configuration
    @EnableJsonWebSignature
    static class Connector {}

    @Test
    void registersTheCamelBeansWhenCamelIsPresent() {
        new WebApplicationContextRunner().withUserConfiguration(Connector.class)
                .withPropertyValues("security.jws.enable=true", "rest.authorization.enabled=true")
                .run(context -> assertThat(context).hasSingleBean(JWSRoute.class).hasSingleBean(JWSProcessor.class)
                        .hasSingleBean(AuthRouteBuilder.class).hasSingleBean(AuthProcessor.class).hasSingleBean(AuthConfig.class));
    }
}
