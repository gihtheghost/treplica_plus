/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.common;

import java.util.Arrays;

import br.unicamp.treplica.ProcessId;

/**
 * This class implements a process id that can also be used for
 * unicast addressing. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPProcessId implements ProcessId {
    private static final long serialVersionUID = -4450891110647090858L;
    
    private byte[] address;
    private int port;
    
    /**
     * Creates a new process id with the provided ip address and port. <p>
     * 
     * @param address the raw internet protocol address of the process in
     *                network byte order (highest order byte at index 0).
     * @param port the port the process listens to.
     */
    public UDPProcessId(byte[] address, int port) {
        this.address = address;
        this.port = port;
    }
    
    /**
     * Returns the raw internet protocol address of the process. <p>
     * 
     * @return the raw internet protocol address of the process in
     *         network byte order (highest order byte at index 0).
     */
    public byte[] getAddress() {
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

    /* (non-Javadoc)
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof UDPProcessId) {
            UDPProcessId id = (UDPProcessId) o;
            return Arrays.equals(address, id.address) && 
                   port == id.port;
        }
        return false;
    }

    /* (non-Javadoc)
     * @see Object#hashCode()
     */
    public int hashCode() {
        return (Arrays.hashCode(address) << 16) + port;
    }

    /* (non-Javadoc)
     * @see Comparable#compareTo(Object)
     */
    public int compareTo(Object o) {
        byte[] us = address;
        byte[] them = ((UDPProcessId) o).address;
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
        StringBuffer buffer = new StringBuffer();
        for (int i = 0; i < address.length; i++) {
            int unsigned = address[i] & 0xFF;
            buffer.append(unsigned);
            buffer.append(".");
        }
        buffer.setLength(buffer.length() - 1);
        return buffer.toString();
    }

}
