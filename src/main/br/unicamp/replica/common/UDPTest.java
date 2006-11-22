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

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.SocketAddress;

public class UDPTest {

    private static int MAX_UDP_SIZE = 65536;
    private static String uIP = "10.23.23.1";
    private static int uPort = 2342;
    private static String mIP = "228.0.0.1";
    private static int mPort = 6666;
    
    
    public static void main(String[] args) throws IOException {
        if ("-s".equals(args[0])) {
            sender();
        } else if ("-ur".equals(args[0])) {
            uReceiver();
        } else if ("-mr".equals(args[0])) {
            mReceiver();
        }
    }

    private static void uReceiver() throws IOException {
        DatagramSocket socket = new DatagramSocket(uPort);
        System.out.println("Listening at: " + socket.getLocalSocketAddress());
        System.out.println("Buffer size: " + socket.getReceiveBufferSize());
        
        byte[] buffer = new byte[MAX_UDP_SIZE];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        while (true) {
            socket.receive(packet);
            System.out.println("Received packet from: " + packet.getSocketAddress());
            System.out.println("Length: " + packet.getLength());
            System.out.println("Data: " + new String(packet.getData()));
        }
        
    }

    private static void mReceiver() throws IOException {
        MulticastSocket socket = new MulticastSocket(mPort);
        socket.setInterface(InetAddress.getByName(uIP));
        socket.joinGroup(InetAddress.getByName(mIP));
        System.out.println("Listening at: " + socket.getLocalSocketAddress());
        System.out.println("Buffer size: " + socket.getReceiveBufferSize());
        System.out.println("Interface: " + socket.getNetworkInterface());
        
        byte[] buffer = new byte[MAX_UDP_SIZE];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        while (true) {
            socket.receive(packet);
            System.out.println("Received packet from: " + packet.getSocketAddress());
            System.out.println("Length: " + packet.getLength());
            System.out.println("Data: " + new String(packet.getData()));
        }
    }

    private static void sender() throws IOException {
        System.out.println("Unicast");
        DatagramSocket socket = new DatagramSocket();
        System.out.println("Bound: " + socket.getLocalSocketAddress());
        System.out.println("Buffer size: " + socket.getReceiveBufferSize());

        char[] payload = "Hello, World!".toCharArray();
        byte[] buffer = new byte[payload.length + 10];
        for (int i = 0; i < payload.length; i++) {
            buffer[i] = (byte) payload[i];
        }

        for (int j = 0; j < 9; j++) {
            buffer[payload.length] = (byte) Integer.toString(j).charAt(0);
            DatagramPacket packet =
                new DatagramPacket(buffer, buffer.length,
                        InetAddress.getByName("127.0.0.1"), uPort);
            socket.send(packet);
        }
        
        System.out.println();
        System.out.println("Multicast");
        MulticastSocket mSocket = new MulticastSocket();
        mSocket.setInterface(InetAddress.getByName(uIP));
        System.out.println("Bound: " + mSocket.getLocalSocketAddress());
        System.out.println("Buffer size: " + mSocket.getReceiveBufferSize());
        System.out.println("Interface: " + mSocket.getNetworkInterface());
        for (int j = 9; j > 0; j--) {
            buffer[payload.length] = (byte) Integer.toString(j).charAt(0);
            DatagramPacket packet =
                new DatagramPacket(buffer, buffer.length,
                        InetAddress.getByName(mIP), mPort);
            mSocket.send(packet);
        }
    }
}
