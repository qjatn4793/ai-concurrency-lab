package com.lab.concurrency.scenario9

import org.springframework.data.jpa.repository.JpaRepository

interface ProjectedOrderRepository : JpaRepository<ProjectedOrder, String>
