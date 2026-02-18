package com.lamborghini.aventador.streamprocessor.dashboard;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * Simple controller to serve the dashboard.
 */
@Controller
public class DashboardViewController {

    @GetMapping("/dashboard")
    public String dashboard() {
        return "forward:/dashboard/index.html";
    }
}
