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
import java.net.MulticastSocket;

public class UDPTest {

    private static int MAX_UDP_SIZE = 65536;
    private static String bindIP = "10.23.23.1";
    private static String mIP = "228.0.0.1";
    private static int mPort = 6666;
    
    
    public static void main(String[] args) throws IOException {
        if ("-s".equals(args[0])) {
            sender();
        } else if ("-r".equals(args[0])) {
            receiver();
        }
    }

    private static void receiver() throws IOException {
        MulticastSocket mSocket = new MulticastSocket(mPort);
        mSocket.setInterface(InetAddress.getByName(bindIP));
        mSocket.joinGroup(InetAddress.getByName(mIP));
        System.out.println("Multicast socket bound: " + mSocket.getLocalSocketAddress());
        System.out.println("Interface: " + mSocket.getNetworkInterface());

        DatagramSocket uSocket = new DatagramSocket();
        System.out.println("Unicast socket bound: " + uSocket.getLocalSocketAddress());
        
        byte[] receiveBuffer = new byte[MAX_UDP_SIZE];
        DatagramPacket receivePacket = new DatagramPacket(receiveBuffer, receiveBuffer.length);
        while (true) {
            mSocket.receive(receivePacket);
            System.out.println("Received multicast packet from: " + receivePacket.getSocketAddress());
            System.out.println("Length: " + receivePacket.getLength());
            System.out.println("Data: " + new String(receivePacket.getData()));
            
            char[] payload = "Got it!".toCharArray();
            byte[] sendBuffer = new byte[payload.length];
            for (int i = 0; i < payload.length; i++) {
                sendBuffer[i] = (byte) payload[i];
            }
            DatagramPacket sendPacket =
                new DatagramPacket(sendBuffer, sendBuffer.length,
                        receivePacket.getAddress(), receivePacket.getPort());
            uSocket.send(sendPacket);
        }
    }

    private static void sender() throws IOException {
        MulticastSocket mSocket = new MulticastSocket(mPort);
        mSocket.setInterface(InetAddress.getByName(bindIP));
        mSocket.joinGroup(InetAddress.getByName(mIP));
        System.out.println("Multicast socket bound: " + mSocket.getLocalSocketAddress());
        System.out.println("Interface: " + mSocket.getNetworkInterface());

        DatagramSocket uSocket = new DatagramSocket();
        System.out.println("Unicast socket bound: " + uSocket.getLocalSocketAddress());

        char[] payload = "Hello, World!".toCharArray();
        byte[] sendBuffer = new byte[payload.length];
        for (int i = 0; i < payload.length; i++) {
            sendBuffer[i] = (byte) payload[i];
        }
        DatagramPacket sendPacket =
            new DatagramPacket(sendBuffer, sendBuffer.length,
                    InetAddress.getByName(mIP), mPort);
        mSocket.send(sendPacket);

        byte[] receiveBuffer = new byte[MAX_UDP_SIZE];
        DatagramPacket receivePacket = new DatagramPacket(receiveBuffer, receiveBuffer.length);
        while (true) {
            uSocket.receive(receivePacket);
            System.out.println("Received packet from: " + receivePacket.getSocketAddress());
            System.out.println("Length: " + receivePacket.getLength());
            System.out.println("Data: " + new String(receivePacket.getData()));
        }
    }
}
