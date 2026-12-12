package cl.rutaexpress.mensajeriakafka.config;

import cl.rutaexpress.mensajeriakafka.security.AutenticacionInternaInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebMvcSecurityConfig implements WebMvcConfigurer {

    private final AutenticacionInternaInterceptor autenticacionInternaInterceptor;

    public WebMvcSecurityConfig(AutenticacionInternaInterceptor autenticacionInternaInterceptor) {
        this.autenticacionInternaInterceptor = autenticacionInternaInterceptor;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(autenticacionInternaInterceptor)
                .addPathPatterns("/api/mensajeria/**")
                .excludePathPatterns(
                        "/actuator",
                        "/actuator/**"
                );
    }
}
