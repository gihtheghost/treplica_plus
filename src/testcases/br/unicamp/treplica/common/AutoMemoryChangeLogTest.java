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
		log = new MemoryChangeLog();
		
		log.openChangeLog(testServer, testChangeLogClient);
		
		changes = testChangeLogClient.readChanges();
		
		if (changes.isEmpty()) {
			System.out.println("openChangeLog ok.");
		}
		
		log.writeChange("change1");
		log.writeChange("change2");
		log.writeChange("change3");

		log.loadChangeBlocks(testChangeLogClient);
		
		changes = testChangeLogClient.readChanges();
		
		if (changes.size() == 2) {
			System.out.println("writeChange ok.");
		}
		
		log.closeChangeLog();
	}
	
	
}

