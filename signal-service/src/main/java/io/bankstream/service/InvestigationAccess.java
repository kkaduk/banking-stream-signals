package io.bankstream.service;

import io.bankstream.oracle.OracleSignalStore;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/** The TLS connector authenticates the client. Never use forwarded identity headers. */
@Configuration(proxyBeanMethods = false)
class InvestigationAccess implements WebMvcConfigurer, HandlerInterceptor {
    private final OracleSignalStore store;

    private final boolean protectedApi;

    InvestigationAccess(OracleSignalStore store, @Value("${signals.api.protected:true}") boolean protectedApi) {
        this.protectedApi = protectedApi;
        this.store = store;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        if (protectedApi) {
            registry.addInterceptor(this);
        }
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        if (!(handler instanceof HandlerMethod method) || !SignalQueryController.class.isAssignableFrom(method.getBeanType())) {
            return true;
        }
        response.setHeader("Cache-Control", "no-store");
        String operation = method.getMethod().getName();
        String purpose = request.getHeader("X-Investigation-Purpose");
        if (purpose == null || !purpose.matches("[A-Z][A-Z0-9_]{0,39}")) {
            purpose = null;
        }
        String id = null;
        if (request.getAttribute(HandlerMapping.URI_TEMPLATE_VARIABLES_ATTRIBUTE) instanceof Map<?, ?> variables
                && variables.size() == 1 && variables.values().iterator().next() instanceof String value
                && value.length() <= 256 && value.codePoints().noneMatch(Character::isISOControl)) {
            id = value;
        }
        String fingerprint = null;
        if (request.isSecure() && request.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain && chain.length > 0) {
            fingerprint = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(chain[0].getEncoded()));
        }
        try {
            if (store.authorize(fingerprint, purpose, operation, id)) {
                return true;
            }
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
        } catch (SQLException failure) {
            response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
        }
        return false;
    }
}
