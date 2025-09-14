#include "file_read.h"
#include <fstream>
#include <sstream>
#include <algorithm>

bool FileReader::load(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) return false;

    std::string line, section;
    while (std::getline(f, line)) {
        if (line.empty() || line[0] == '#') continue;
        if (line.front() == '[' && line.back() == ']') {
            section = line.substr(1, line.size() - 2);
            continue;
        }
        auto pos = line.find('=');
        if (pos == std::string::npos) continue;
        std::string key = line.substr(0, pos);
        std::string val = line.substr(pos + 1);
        data[section][key] = val;
    }
    return true;
}

std::string FileReader::get(const std::string& section, const std::string& key, const std::string& def) const {
    auto sit = data.find(section);
    if (sit == data.end()) return def;
    auto kit = sit->second.find(key);
    if (kit == sit->second.end()) return def;
    return kit->second;
}
