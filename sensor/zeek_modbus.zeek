@load base/protocols/modbus

event zeek_init()
{
    Analyzer::register_for_ports(Analyzer::ANALYZER_MODBUS, set(5020/tcp));
}
