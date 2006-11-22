/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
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

package br.unicamp.replica.common;

import java.net.InetAddress;

import br.unicamp.replica.ProcessId;

/**
 * This class implements a process id that can also be used to do
 * unicast addressing. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPProcessId implements ProcessId {
    private static final long serialVersionUID = 6416649229971908262L;

    private InetAddress _address;
    private int _port;
    
    public UDPProcessId(InetAddress address, int port) {
        _address = address;
        _port = port;
    }
    
    public InetAddress getAddress() {
        return _address;
    }
    
    public int getPort() {
        return _port;
    }

    /**
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof UDPProcessId) {
            UDPProcessId id = (UDPProcessId) o;
            return _address.equals(id._address) && 
                   _port == id._port;
        }
        return false;
    }

    /**
     * @see java.lang.Comparable#compareTo(java.lang.Object)
     */
    public int compareTo(Object arg0) {
        return 0;
    }

}
