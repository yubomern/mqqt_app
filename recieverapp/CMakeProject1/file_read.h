#pragma once
#include <string>
#include <map>

class FileReader {
public:
    bool load(const std::string& path);
    std::string get(const std::string& section, const std::string& key, const std::string& def = "") const;
private:
    std::map<std::string, std::map<std::string, std::string>> data;
};
