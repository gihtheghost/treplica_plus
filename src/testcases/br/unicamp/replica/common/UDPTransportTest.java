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
import java.net.UnknownHostException;

import junit.framework.TestCase;

public class UDPTransportTest extends TestCase {

    protected void setUp() {
    }

    public void testProcessIdEquals() throws UnknownHostException {
        UDPProcessId id1
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 23);
        UDPProcessId id2
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 42);
        UDPProcessId id3
            = new UDPProcessId(InetAddress.getByName("127.0.1.0"), 23);
        UDPProcessId id4
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 23);
        
        assertEquals(InetAddress.getByName("127.0.0.1"), id1.getAddress());
        assertEquals(23, id1.getPort());
        assertTrue(id1.equals(id4));
        assertFalse(id1.equals(id2));
        assertFalse(id1.equals(id3));
    }

    public void testProcessIdCompare() throws UnknownHostException {
        UDPProcessId id1
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 23);
        UDPProcessId id2
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 5);
        UDPProcessId id3
            = new UDPProcessId(InetAddress.getByName("127.0.1.0"), 23);
        UDPProcessId id4
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 23);
        
        assertEquals(0, id1.compareTo(id4));
        assertTrue(id1.compareTo(id2) > 0);
        assertTrue(id1.compareTo(id3) < 0);
    }
}
