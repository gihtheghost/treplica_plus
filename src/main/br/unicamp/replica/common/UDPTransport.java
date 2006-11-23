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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.io.StreamCorruptedException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.MulticastSocket;
import java.net.UnknownHostException;
import java.util.LinkedList;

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
 * subnet (assuming there isn't an explicit multicast route). If this subnet
 * isn't suitable for multicast (firewalled) and the host has more interfaces,
 * an explicit route for multicast traffic can be created:
 *    route add -net 224.0.0.0/4 eth0
 * Binding to a specific interface complicates matters unecessarily.
 * 
 * FIXME: Document class.
 * FIXME: Stablish a maximum size for the receive queue.
 * FIXME: Exception handling.
 * FIXME: Serialization code.
 * FIXME: Unit tests. 
 * FIXME: Check concurrency of marshaller.
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPTransport implements Transport {

    protected static int MAX_UDP_SIZE = 65536;
    private static String multicastIP = "225.0.0.0";
    private static int multicastPort = 6666;
    
    private ByteArrayOutputStream _outBuffer;
    private DatagramSocket _uSocket;
    private MulticastSocket _mSocket;
    protected LinkedList _messageQueue;

    public UDPTransport() {
        try {
            _outBuffer = new ByteArrayOutputStream();
            _uSocket = new DatagramSocket();
            _mSocket = new MulticastSocket(multicastPort);
            _mSocket.joinGroup(InetAddress.getByName(multicastIP));
            _messageQueue = new LinkedList();
            Thread t = new Thread(new Receiver(_uSocket));
            t.setDaemon(true);
            t.start();
            t = new Thread(new Receiver(_mSocket));
            t.setDaemon(true);
            t.start();
        } catch (IOException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
    }

    public ProcessId getId() {
        return new UDPProcessId(_uSocket.getLocalAddress(),
                                _uSocket.getLocalPort());
    }
    
    public Message receiveMessage() {
        return receiveMessage(0);
    }
    
    public Message receiveMessage(int timeout) {
        synchronized (_messageQueue) {
            if (_messageQueue.size() == 0) {
                try {
                    _messageQueue.wait(timeout);
                } catch (InterruptedException e) {
                }
            }
            if (_messageQueue.size() == 0) {
                return null; /* Timeout */
            }
            return (Message) _messageQueue.removeFirst();
        }
    }
    
    public void sendMessage(Serializable message) {
        sendMessage(message, null);
    }
    
    public void sendMessage(Serializable message, ProcessId destination) {
        try {
            byte[] buffer = marshall(message); 
            DatagramPacket packet;
            if (destination == null) {
                packet = new DatagramPacket(buffer, buffer.length,
                        InetAddress.getByName(multicastIP), multicastPort);
            } else {
                UDPProcessId id = (UDPProcessId) destination;
                packet = new DatagramPacket(buffer, buffer.length,
                        id.getAddress(), id.getPort());
            }
            _uSocket.send(packet);
        } catch (UnknownHostException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        } catch (IOException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
    }
    
    protected byte[] marshall(Serializable o) throws IOException {
        _outBuffer.reset();
        ObjectOutputStream out = new ObjectOutputStream(_outBuffer);
        out.writeObject(o);
        return _outBuffer.toByteArray();
    }
    
    protected Serializable unmarshall(byte[] buffer, int length) 
            throws StreamCorruptedException, IOException, ClassNotFoundException {
        ObjectInputStream in =
            new ObjectInputStream(new ByteArrayInputStream(buffer, 0, length));
        return (Serializable) in.readObject();
    }
    
    private class Receiver implements Runnable {

        private DatagramSocket _socket;

        protected Receiver(DatagramSocket socket) {
            _socket = socket;
        }

        public void run() {
            byte[] receiveBuffer = new byte[MAX_UDP_SIZE];
            DatagramPacket receivePacket =
                new DatagramPacket(receiveBuffer, receiveBuffer.length);
            while (true) {
                try {
                    _socket.receive(receivePacket);
                    UDPMessage message = 
                        new UDPMessage(unmarshall(receivePacket.getData(), 
                                                  receivePacket.getLength()),
                                       new UDPProcessId(receivePacket.getAddress(),
                                                        receivePacket.getPort()),
                                       new UDPProcessId(_socket.getLocalAddress(),
                                                        _socket.getLocalPort()));
                    synchronized (_messageQueue) {
                        _messageQueue.addLast(message);
                        _messageQueue.notify();
                    }
                } catch (IOException e) {
                    // TODO Auto-generated catch block
                    e.printStackTrace();
                } catch (ClassNotFoundException e) {
                    // TODO Auto-generated catch block
                    e.printStackTrace();
                }
            }
        }

    }

}
