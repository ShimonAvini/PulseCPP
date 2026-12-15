#include <crow.h>
#include <nlohmann/json.hpp>
#include <sqlite3.h>
#include <iostream>

int main() {

    // print the sqlite version
    std::cout << "[PulseCPP] SQLite Version: " << sqlite3_libversion() << "\n";

    //create server
    crow::SimpleApp app;

    // api config
    CROW_ROUTE(app, "/health")([](){
        nlohmann::json res = {{"status", "ok"}, {"engine", "PulseCPP"}};
        return crow::response(200, res.dump());
    });

    //start server
    std::cout << "[PulseCPP] Starting server on port 8080...\n";
    app.port(8080).multithreaded().run();

    return 0;
}
