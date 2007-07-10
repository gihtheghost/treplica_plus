/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.treplica.common;

import java.net.InetAddress;

import br.unicamp.treplica.ProcessId;

/**
 * This class implements a process id that can also be used for
 * unicast addressing. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPProcessId implements ProcessId {
    private static final long serialVersionUID = 6416649229971908262L;

    private InetAddress address;
    private int port;
    
    /**
     * Creates a new process id with the provided ip address and port. <p>
     * 
     * @param address the internet protocol address of the process.
     * @param port the port the process listens to.
     */
    public UDPProcessId(InetAddress address, int port) {
        this.address = address;
        this.port = port;
    }
    
    /**
     * Returns the internet protocol address of the process. <p>
     * 
     * @return the internet protocol address of the process.
     */
    public InetAddress getAddress() {
        return address;
    }
    
    /**
     * Returns the port the process listens to. <p>
     * 
     * @return the port the process listens to.
     */
    public int getPort() {
        return port;
    }

    /**
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof UDPProcessId) {
            UDPProcessId id = (UDPProcessId) o;
            return address.equals(id.address) && 
                   port == id.port;
        }
        return false;
    }

    /**
     * @see Object#hashCode()
     */
    public int hashCode() {
        return (address.hashCode() << 16) + port;
    }

    /**
     * @see java.lang.Comparable#compareTo(java.lang.Object)
     */
    public int compareTo(Object o) {
        byte[] us = address.getAddress();
        byte[] them = ((UDPProcessId) o).address.getAddress();
        for (int i = 0; i < us.length; i++) {
            if (us[i] > them[i]) {
                return 1;
            } else if (us[i] < them[i]) {
                return -1;
            }
        }
        if (port > ((UDPProcessId) o).port) {
            return 1;
        } else if (port < ((UDPProcessId) o).port) {
            return -1;
        }
        return 0;
    }

    public String toString() {
        return address + ":" + port;
    }
    
}
