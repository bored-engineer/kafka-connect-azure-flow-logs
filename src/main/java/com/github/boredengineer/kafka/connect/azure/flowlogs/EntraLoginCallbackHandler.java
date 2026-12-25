package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.auth.SaslExtensionsCallback;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;

import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Lets the Kafka consumer log in to Event Hubs with a Microsoft Entra ID token. */
public final class EntraLoginCallbackHandler implements AuthenticateCallbackHandler {

    /** Consumer properties through which the credential object and token scope are handed over. */
    static final String CREDENTIAL = "flowlog.entra.credential";
    static final String SCOPE = "flowlog.entra.scope";

    private record Token(String value, long lifetimeMs) implements OAuthBearerToken {
        @Override
        public Set<String> scope() {
            return Set.of();
        }

        @Override
        public String principalName() {
            return "azure";
        }

        @Override
        public Long startTimeMs() {
            return null;
        }
    }

    private TokenCredential credential;
    private String scope;

    @Override
    public void configure(Map<String, ?> configs, String mechanism, List<AppConfigurationEntry> jaasConfig) {
        credential = (TokenCredential) configs.get(CREDENTIAL);
        scope = (String) configs.get(SCOPE);
    }

    @Override
    public void handle(Callback[] callbacks) throws IOException, UnsupportedCallbackException {
        for (Callback callback : callbacks) {
            if (callback instanceof OAuthBearerTokenCallback) {
                AccessToken token;
                try {
                    token = credential.getTokenSync(new TokenRequestContext().addScopes(scope));
                } catch (RuntimeException e) {
                    throw new IOException("Failed to get a Microsoft Entra ID token for Event Hubs", e);
                }
                ((OAuthBearerTokenCallback) callback).token(
                        new Token(token.getToken(), token.getExpiresAt().toInstant().toEpochMilli()));
            } else if (!(callback instanceof SaslExtensionsCallback)) {
                throw new UnsupportedCallbackException(callback);
            }
        }
    }

    @Override
    public void close() {}
}
