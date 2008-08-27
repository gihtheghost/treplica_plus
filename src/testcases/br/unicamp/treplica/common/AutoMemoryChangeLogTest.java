/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Luiz Eduardo Buzato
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

import java.util.ArrayList;
import java.lang.String;
import java.io.Serializable;

public class AutoMemoryChangeLogTest {
	
	private static final String testServer = "192.168.0.151:6667";
	
	private static ArrayList<Serializable> changes = new ArrayList<Serializable>();
	
	private static TestChangeLogClient testChangeLogClient;
	private static MemoryChangeLog log;
	
	
	public static void main(String args[]) throws Exception {
		testChangeLogClient = new TestChangeLogClient();
		log = new MemoryChangeLog(testServer);
		
		log.open(testChangeLogClient);
		
		changes = testChangeLogClient.changes;
		
		if (changes.isEmpty()) {
			System.out.println("openChangeLog ok.");
		}
		
		log.writeChange("change1");
		log.writeChange("change2");
		log.writeChange("change3");

		log.loadChangeBlocks(testChangeLogClient);
		
		changes = testChangeLogClient.changes;
		
		if (changes.size() == 3) {
			System.out.println("writeChange ok.");
		}
		
		log.close();
	}
	
	
}

