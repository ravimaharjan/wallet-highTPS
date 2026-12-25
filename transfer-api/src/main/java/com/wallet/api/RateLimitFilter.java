package com.wallet.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;

/**
 * Per-user token bucket in Redis (NFR-10). Above capacity the API answers 429 instead of queueing without bound,
 * so overload degrades gracefully. Identity comes from the X-User-Id header for now (JWT subject once auth is wired).
 */
@Component
public class RateLimitFilter extends OncePerRequestFilter {

    private final StringRedisTemplate redis;
    private final ApiProperties props;
    private final DefaultRedisScript<Long> script;

    public RateLimitFilter(StringRedisTemplate redis, ApiProperties props) {
        this.redis = redis;
        this.props = props;
        this.script = new DefaultRedisScript<>();
        this.script.setLocation(new ClassPathResource("token-bucket.lua"));
        this.script.setResultType(Long.class);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !props.rateLimit().enabled() || !request.getRequestURI().startsWith("/transfers") || !"POST".equals(request.getMethod());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String user = req.getHeader("X-User-Id");
        if (user == null || user.isBlank()) user = req.getRemoteAddr();
        Long allowed = redis.execute(script, List.of("rl:" + user),
                Integer.toString(props.rateLimit().capacity()),
                Integer.toString(props.rateLimit().refillPerSecond()),
                Long.toString(System.currentTimeMillis()));
        if (allowed != null && allowed == 1L) {
            chain.doFilter(req, res);
        } else {
            res.setStatus(429);
            res.setHeader("Retry-After", "1");
        }
    }
}
