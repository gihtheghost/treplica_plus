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

package br.unicamp.replica.examples;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.Random;

import br.unicamp.replica.Command;
import br.unicamp.replica.DistributedStateMachine;
import br.unicamp.replica.ReplicaException;

public class BankRun implements Runnable {
    
    private String _type;
    private PositiveBank _branch;
    private DistributedStateMachine _stateMachine;
    
    public BankRun(String type) throws ReplicaException {
        _type = type;
        _stateMachine = 
            DistributedStateMachine.createJGroupsDSM(new PositiveBank(), "BankRun");
        _branch = (PositiveBank) _stateMachine.getStateMachine();
    }
    
    public int getBalance() {
        return _branch.getBalance();
    }
    
    public void run() {
        try {
            if ("normal".equals(_type)) {
                normalBank();
            } else if ("ran".equals(_type)) {
                ranBank();
            } else if ("magic".equals(_type)) {
                magicBank();
            }
        } catch (ReplicaException e) {
            throw new RuntimeException(e);
        }
    }
    
    private void normalBank() throws ReplicaException {
        BufferedReader terminal =
            new BufferedReader(new InputStreamReader(System.in));
        while (true) {
            System.out.print("> ");
            String operation = null;
            try {
                operation = terminal.readLine();
            } catch (IOException e) {
                e.printStackTrace();
            }
            if (operation == null || operation.length() == 0) {
                continue;
            }
            if ("q".equals(operation)) {
                System.exit(0);
            } else if ('b' == operation.charAt(0)) {
                System.out.println(_branch.getBalance());
            } else if ('d' == operation.charAt(0) && operation.length() > 2) {
                Command t =
                    _branch.new DepositCommand(
                            Integer.parseInt(operation.substring(2)));
                _stateMachine.execute(t);
            } else if ('w' == operation.charAt(0) && operation.length() > 2) {
                Command t =
                    _branch.new WithdrawCommand(
                            Integer.parseInt(operation.substring(2)));
                _stateMachine.execute(t);
            } 
        }
    }

    private void ranBank() throws ReplicaException {
        int change = new Random().nextInt(100) + 1;
        System.out.println("My change is: " + change);
        while (true) {
            if (_branch.getBalance() > 100) { // Put while here to see sync vs async
                Command t =
                    _branch.new WithdrawCommand(_branch.getBalance() - change);
                _stateMachine.execute(t);
            }
            synchronized (_branch) {
                try {
                    _branch.wait();
                } catch (InterruptedException e) {
                }
            }
        }
    }

    private void magicBank() throws ReplicaException {
        for (int i = 0; i < 200; i++) {
            Command t = _branch.new DepositCommand(1000);
            _stateMachine.execute(t);
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
            }
        }
    }

    public static void main(String[] args) throws ReplicaException {
        if (args.length != 1 || (!"normal".equals(args[0]) &&
                !"ran".equals(args[0]) &&
                !"magic".equals(args[0]) &&
                !"localmagic".equals(args[0]))) {
            System.out.println("Usage: java BankRun normal or");
            System.out.println("       java BankRun ran or");
            System.out.println("       java BankRun magic or");
            System.out.println("       java BankRun localmagic");
            System.exit(0);
        }
        if (!"localmagic".equals(args[0])) {
            new BankRun(args[0]).run();
        } else {
            BankRun ranBank1 = new BankRun("ran");
            BankRun ranBank2 = new BankRun("ran");
            BankRun ranBank3 = new BankRun("ran");
            BankRun magicBank = new BankRun("magic");
            new Thread(ranBank1).start();
            new Thread(ranBank2).start();
            new Thread(ranBank3).start();
            new Thread(magicBank).start();
            
            try {
                Thread.sleep(24000);
            } catch (InterruptedException e) {
            }
            
            System.out.println("Balance ranBank1: " + ranBank1.getBalance());
            System.out.println("Balance ranBank2: " + ranBank2.getBalance());
            System.out.println("Balance ranBank3: " + ranBank3.getBalance());
            System.out.println("Balance magicBank: " + magicBank.getBalance());
        }
    }
}
