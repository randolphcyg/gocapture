package libpcap

import "github.com/google/gopacket/pcap"

// Address describes one interface address returned by libpcap.
type Address struct {
	IP      string `json:"ip,omitempty"`
	Netmask string `json:"netmask,omitempty"`
}

// Interface describes one capture-capable interface discovered by libpcap.
type Interface struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Addresses   []Address `json:"addresses,omitempty"`
}

// Interfaces lists capture-capable interfaces known to libpcap.
func Interfaces() ([]Interface, error) {
	devices, err := pcap.FindAllDevs()
	if err != nil {
		return nil, err
	}
	out := make([]Interface, 0, len(devices))
	for _, dev := range devices {
		iface := Interface{Name: dev.Name, Description: dev.Description}
		for _, addr := range dev.Addresses {
			iface.Addresses = append(iface.Addresses, Address{IP: addr.IP.String(), Netmask: addr.Netmask.String()})
		}
		out = append(out, iface)
	}
	return out, nil
}
