package com.xiaophim

import android.content.Context
import com.lagradost.cloudstream3.plugins.CloudstreamPlugin
import com.lagradost.cloudstream3.plugins.Plugin

@CloudstreamPlugin
class XiaoPhimPlugin : Plugin() {
    override fun load(context: Context) {
        registerMainAPI(XiaoPhimProvider())
    }
}
