"""Business dashboard (Streamlit) over the dbt marts (star schema).

Second page of the app: it reads `fact_orders` + the dimensions from the DuckDB
warehouse. Streamlit auto-discovers it from the `pages/` folder (sidebar nav).
"""
from __future__ import annotations

import os

import duckdb
import pandas as pd
import streamlit as st

WAREHOUSE = os.environ.get("DBT_DUCKDB_PATH", "../data/warehouse.duckdb")


@st.cache_data(ttl=30)
def query(sql: str) -> pd.DataFrame:
    """Run one read-only query against the warehouse."""
    con = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        return con.execute(sql).fetch_df()
    finally:
        con.close()


def main() -> None:
    st.set_page_config(page_title="ecom-lakehouse · business", page_icon="💰", layout="wide")
    st.title("💰 ecom-lakehouse · Business")
    st.caption(f"warehouse: `{WAREHOUSE}` · source: dbt marts (fact_orders + dimensions)")

    # --- KPIs ----------------------------------------------------------------
    kpi = query(
        """
        select
            count(distinct order_id)   as orders,
            sum(quantity)              as units,
            round(sum(line_amount), 2) as revenue,
            round(avg(line_amount), 2) as avg_line
        from fact_orders
        """
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Orders", f"{int(kpi['orders']):,}")
    c2.metric("Units", f"{int(kpi['units']):,}")
    c3.metric("Revenue", f"{kpi['revenue']:,.2f}")
    c4.metric("Avg line amount", f"{kpi['avg_line']:,.2f}")

    # --- Revenue by category -------------------------------------------------
    st.subheader("Revenue by category")
    by_category = query(
        """
        select p.category_name,
               round(sum(f.line_amount), 2) as revenue,
               sum(f.quantity)              as units
        from fact_orders f
        join dim_product p on f.product_key = p.product_key
        group by 1
        order by revenue desc
        """
    )
    if not by_category.empty:
        st.bar_chart(by_category, x="category_name", y="revenue")
    else:
        st.info("No orders in the marts yet.")

    # --- Revenue by month ----------------------------------------------------
    st.subheader("Revenue by month")
    by_month = query(
        """
        select strftime(f.order_date, '%Y-%m') as month,
               round(sum(f.line_amount), 2)   as revenue,
               count(distinct f.order_id)     as orders
        from fact_orders f
        group by 1
        order by 1
        """
    )
    if not by_month.empty:
        st.bar_chart(by_month, x="month", y="revenue")

    # --- Top products / customers -------------------------------------------
    left, right = st.columns(2)
    with left:
        st.subheader("Top products")
        top_products = query(
            """
            select p.title,
                   round(sum(f.line_amount), 2) as revenue,
                   sum(f.quantity)              as units
            from fact_orders f
            join dim_product p on f.product_key = p.product_key
            group by 1
            order by revenue desc
            limit 10
            """
        )
        st.dataframe(top_products, use_container_width=True, hide_index=True)
    with right:
        st.subheader("Top customers")
        top_customers = query(
            """
            select c.customer_name,
                   count(distinct f.order_id)   as orders,
                   round(sum(f.line_amount), 2) as revenue
            from fact_orders f
            join dim_customer c on f.customer_key = c.customer_key
            group by 1
            order by revenue desc
            limit 10
            """
        )
        st.dataframe(top_customers, use_container_width=True, hide_index=True)

    # --- Raw fact (for transparency) ----------------------------------------
    with st.expander("fact_orders (raw)"):
        st.dataframe(
            query("select * from fact_orders order by order_id"),
            use_container_width=True,
            hide_index=True,
        )


if __name__ == "__main__":
    main()
