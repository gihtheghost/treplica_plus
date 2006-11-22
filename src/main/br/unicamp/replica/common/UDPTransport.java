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

import java.io.Serializable;

import br.unicamp.replica.ProcessId;

/**
 * This class implements a UDP multicast transport. It allows to send and
 * receive multicast and unicast messages. Unicast adressing is done using
 * the process id object returned by <code>getId()</code>. <p>
 * 
 * Size limit for UDP packets 64KB. Sender will fail with "IOException: Message too long"
 * if this limit is reached. Size of receive or send buffers seem not to
 * affect this limit.
 * 
 * It seems to be possible to reuse receive packets.
 * 
 * Packet length is exactly the length of the sending buffer, not the receiving.
 * 
 * When sending to multicast addresses, packets are sent to the default gateway
 * subnet (assuming there isn't an explicit multicast route). Sockets must
 * be explicitly bound if that's not the case. Use setInterface(). Both send
 * and receiving sockets must be explicitly bound. Also, the sending socket
 * must set -Djava.net.preferIPv4Stack=true or the packet will go to the IPv6
 * interface.
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPTransport implements Transport {

    public UDPTransport() {
    }

    public ProcessId getId() {
        return new UDPProcessId();
    }
    
    public Message receiveMessage() {
        return receiveMessage(0);
    }
    
    public Message receiveMessage(int timeout) {
        return null;
    }
    
    public void sendMessage(Serializable message) {
        sendMessage(message, null);
    }
    
    public void sendMessage(Serializable message, ProcessId destination) {
        
    }
}
