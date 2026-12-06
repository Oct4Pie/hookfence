package relay.api;

import io.swagger.v3.oas.annotations.enums.SecuritySchemeType;
import io.swagger.v3.oas.annotations.security.SecurityScheme;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.crypto.password.Pbkdf2PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;
import relay.RelaySettings;

@Configuration
@SecurityScheme(name = "apiKey", type = SecuritySchemeType.APIKEY,
        in = io.swagger.v3.oas.annotations.enums.SecuritySchemeIn.HEADER, paramName = "X-API-Key")
public class Security {
    @Bean
    PasswordEncoder adminPasswordEncoder() {
        return Pbkdf2PasswordEncoder.defaultsForSpringSecurity_v5_8();
    }

    @Bean
    InMemoryUserDetailsManager adminUser(RelaySettings settings, PasswordEncoder encoder) {
        String password = settings.adminKey().isBlank() ? UUID.randomUUID().toString() : settings.adminKey();
        return new InMemoryUserDetailsManager(User.withUsername("admin")
                .password(encoder.encode(password)).roles("ADMIN").build());
    }

    @Bean
    @Order(1)
    SecurityFilterChain admin(HttpSecurity http) throws Exception {
        return http.securityMatcher("/admin", "/admin/**").authorizeHttpRequests(auth -> auth.anyRequest().hasRole("ADMIN"))
                .httpBasic(Customizer.withDefaults()).build();
    }

    @Bean
    @Order(2)
    SecurityFilterChain api(HttpSecurity http, RelaySettings settings) throws Exception {
        return http.sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .csrf(csrf -> csrf.disable())
                .authorizeHttpRequests(auth -> auth
                        .dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                        .requestMatchers("/actuator/health/**", "/actuator/prometheus",
                                "/v3/api-docs/**", "/swagger-ui/**", "/swagger-ui.html").permitAll()
                        .anyRequest().authenticated())
                .exceptionHandling(errors -> errors.authenticationEntryPoint(
                        (request, response, exception) -> response.sendError(HttpServletResponse.SC_UNAUTHORIZED)))
                .addFilterBefore(new ApiKeyFilter(settings), AnonymousAuthenticationFilter.class).build();
    }

    record Principal(String tenant, boolean admin) {}

    private static final class ApiKeyFilter extends OncePerRequestFilter {
        private final Map<String, String> tenantKeys = new LinkedHashMap<>();
        private final String adminKey;

        private ApiKeyFilter(RelaySettings settings) {
            adminKey = settings.adminKey();
            for (String pair : settings.tenantKeys().split(",")) {
                if (pair.isBlank()) {
                    continue;
                }
                String[] parts = pair.split("=", 2);
                if (parts.length != 2 || !parts[0].matches("[A-Za-z0-9_-]{1,100}") || parts[1].isBlank()
                        || parts[1].equals(adminKey) || tenantKeys.containsKey(parts[0])
                        || tenantKeys.containsValue(parts[1])) {
                    throw new IllegalArgumentException("Invalid or duplicate configured relay API key");
                }
                tenantKeys.put(parts[0], parts[1]);
            }
        }

        @Override
        protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                throws ServletException, IOException {
            String key = request.getHeader("X-API-Key");
            if (key != null && !key.isBlank()) {
                Principal principal = authenticate(key);
                if (principal != null) {
                    var authority = new SimpleGrantedAuthority(principal.admin() ? "ROLE_ADMIN" : "ROLE_TENANT");
                    SecurityContextHolder.getContext().setAuthentication(
                            UsernamePasswordAuthenticationToken.authenticated(principal, null, List.of(authority)));
                }
            }
            chain.doFilter(request, response);
        }

        private Principal authenticate(String key) {
            if (!adminKey.isBlank() && matches(key, adminKey)) {
                return new Principal(null, true);
            }
            for (var entry : tenantKeys.entrySet()) {
                if (matches(key, entry.getValue())) {
                    return new Principal(entry.getKey(), false);
                }
            }
            return null;
        }

        private static boolean matches(String actual, String expected) {
            return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                    actual.getBytes(StandardCharsets.UTF_8));
        }
    }
}
